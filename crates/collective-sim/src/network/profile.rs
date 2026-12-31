//! Integer-only network link profiles, Tor circuit profiles, reachability
//! resolution, and quantized jitter/serialization math (ADRs 0005, 0006, 0008).
//!
//! All latency, jitter, bandwidth serialization, and drop probability
//! calculations use strictly exact integer arithmetic (`u64` / `u128`) with
//! zero floating-point operations so every simulation seed repeats
//! bit-for-bit across CPUs and platforms.

use std::fmt;

use collective_runtime::{DeterministicRng, DurationNs};
use collective_transport::{ReachabilityMode, TransportKind};

/// Default quantization granularity for sampled link and circuit jitter
/// (`1 microsecond = 1_000 ns`, ADR 0005).
pub const DEFAULT_JITTER_QUANTUM: DurationNs = DurationNs::from_micros(1);

/// Exact rational probability `numerator / denominator` sampled via integer
/// rejection sampling (zero floating-point math, ADR 0005).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DropRate {
    numerator: u64,
    denominator: u64,
}

impl Default for DropRate {
    fn default() -> Self {
        Self::ZERO
    }
}

impl DropRate {
    /// Zero drop probability (`0 / 1`).
    pub const ZERO: Self = Self {
        numerator: 0,
        denominator: 1,
    };

    /// Guaranteed drop probability (`1 / 1`).
    pub const ALWAYS: Self = Self {
        numerator: 1,
        denominator: 1,
    };

    /// Construct an exact rational probability `numerator / denominator`.
    ///
    /// # Panics
    ///
    /// Panics if `denominator == 0` or `numerator > denominator`.
    #[must_use]
    pub const fn from_ratio(numerator: u64, denominator: u64) -> Self {
        assert!(denominator > 0, "drop rate denominator must be > 0");
        assert!(
            numerator <= denominator,
            "drop rate numerator must be <= denominator"
        );
        Self {
            numerator,
            denominator,
        }
    }

    /// Construct a probability from basis points (`bps / 10_000`, where
    /// `100` = 1% and `10_000` = 100%).
    ///
    /// # Panics
    ///
    /// Panics if `basis_points > 10_000`.
    #[must_use]
    pub const fn from_basis_points(basis_points: u64) -> Self {
        Self::from_ratio(basis_points, 10_000)
    }

    /// Construct a probability from parts per million (`ppm / 1_000_000`).
    ///
    /// # Panics
    ///
    /// Panics if `ppm > 1_000_000`.
    #[must_use]
    pub const fn from_ppm(ppm: u64) -> Self {
        Self::from_ratio(ppm, 1_000_000)
    }

    /// Return the exact numerator.
    #[must_use]
    pub const fn numerator(self) -> u64 {
        self.numerator
    }

    /// Return the exact denominator.
    #[must_use]
    pub const fn denominator(self) -> u64 {
        self.denominator
    }

    /// Return `true` if this drop rate is identically zero.
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.numerator == 0
    }

    /// Sample this probability using `rng`.
    ///
    /// Consumes zero RNG state when `self.is_zero()` or `numerator == denominator`.
    pub fn sample(self, rng: &mut impl DeterministicRng) -> bool {
        rng.gen_bool_ratio(self.numerator, self.denominator)
    }
}

impl fmt::Display for DropRate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.numerator, self.denominator)
    }
}

/// Compute exact integer serialization delay for `bytes` over a link of
/// `bits_per_sec` using ceiling `u128` nanosecond arithmetic (zero floats).
///
/// Uses decimal SI bitrates (`1 Mbps = 1_000_000 bits/s`,
/// `1 MB/s = 8_000_000 bits/s`, per ADR 0008). Returns [`DurationNs::ZERO`]
/// when `bytes == 0` or `bits_per_sec == 0` (unlimited).
#[must_use]
pub const fn serialization_delay_ns(bytes: u64, bits_per_sec: u64) -> DurationNs {
    if bytes == 0 || bits_per_sec == 0 {
        return DurationNs::ZERO;
    }
    let numerator = (bytes as u128) * 8_000_000_000u128;
    let denom = bits_per_sec as u128;
    let nanos = numerator.div_ceil(denom);
    if nanos > u64::MAX as u128 {
        DurationNs::MAX
    } else {
        DurationNs::from_nanos(nanos as u64)
    }
}

/// Compute exact integer bytes serialized during `elapsed` over a link of
/// `bits_per_sec`, clamped to `total_bytes` using floor `u128` arithmetic
/// (zero floats).
///
/// Guarantees reported bytes never exceed the physical link capacity
/// (`bits_per_sec`) and reach exact `total_bytes` once
/// `elapsed >= serialization_delay_ns(total_bytes, bits_per_sec)`.
/// When `bits_per_sec == 0` (unlimited), all `total_bytes` serialize
/// instantaneously.
#[must_use]
pub const fn serialized_bytes_in(elapsed: DurationNs, bits_per_sec: u64, total_bytes: u64) -> u64 {
    if total_bytes == 0 {
        return 0;
    }
    if bits_per_sec == 0 {
        return total_bytes;
    }
    let bytes = ((elapsed.as_nanos() as u128) * (bits_per_sec as u128)) / 8_000_000_000u128;
    if bytes >= total_bytes as u128 {
        total_bytes
    } else {
        bytes as u64
    }
}

/// Convert decimal megabits per second (`1 Mbps = 1_000_000 bits/s`) to
/// `bits_per_sec`.
#[must_use]
pub const fn mbps(megabits_per_sec: u64) -> u64 {
    megabits_per_sec.saturating_mul(1_000_000)
}

/// Convert decimal gigabits per second (`1 Gbps = 1_000_000_000 bits/s`) to
/// `bits_per_sec`.
#[must_use]
pub const fn gbps(gigabits_per_sec: u64) -> u64 {
    gigabits_per_sec.saturating_mul(1_000_000_000)
}

/// Convert decimal bytes per second (`1 MB/s = 1_000_000 bytes/s = 8 Mbps`) to
/// `bits_per_sec`.
#[must_use]
pub const fn bytes_per_sec(bytes_per_sec: u64) -> u64 {
    bytes_per_sec.saturating_mul(8)
}

/// Access-link parameters for a simulated host (ADR 0005).
///
/// Separate `uplink_bps` and `downlink_bps` drive independent per-host
/// directional FIFO queues so asymmetric links (such as 100 Mbps down / 15 Mbps
/// up home broadband) saturate realistically under concurrent transfers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinkProfile {
    /// Uplink bitrate in decimal bits per second (`0` = unlimited).
    pub uplink_bps: u64,
    /// Downlink bitrate in decimal bits per second (`0` = unlimited).
    pub downlink_bps: u64,
    /// Base round-trip propagation latency contributed by this access link.
    pub base_rtt: DurationNs,
    /// Maximum added per-round-trip jitter (split evenly across forward and
    /// return legs and quantized to [`Self::jitter_quantum`]).
    pub max_jitter: DurationNs,
    /// Quantization step for sampled jitter (defaults to `1 us = 1_000 ns`;
    /// `0` means exact 1-nanosecond granularity).
    pub jitter_quantum: DurationNs,
    /// Per-leg packet/request drop probability (maps to
    /// [`collective_transport::TransportError::Unreachable`]).
    pub drop_rate: DropRate,
    /// Per-chunk mid-stream collapse probability once a stream is open (maps
    /// to [`collective_transport::TransportError::Unreachable`], never
    /// `MalformedResponse`, per ADR 0006).
    pub mid_stream_drop_rate: DropRate,
}

impl Default for LinkProfile {
    fn default() -> Self {
        Self::home_broadband()
    }
}

impl LinkProfile {
    /// Construct a custom [`LinkProfile`] with zero jitter and zero loss.
    #[must_use]
    pub const fn new(downlink_bps: u64, uplink_bps: u64, base_rtt: DurationNs) -> Self {
        Self {
            uplink_bps,
            downlink_bps,
            base_rtt,
            max_jitter: DurationNs::ZERO,
            jitter_quantum: DEFAULT_JITTER_QUANTUM,
            drop_rate: DropRate::ZERO,
            mid_stream_drop_rate: DropRate::ZERO,
        }
    }

    /// Asymmetric home broadband profile (ADR 0005):
    /// 100 Mbps downlink, 15 Mbps uplink, 20 ms base RTT, up to 4 ms jitter,
    /// zero baseline packet loss.
    #[must_use]
    pub const fn home_broadband() -> Self {
        Self {
            uplink_bps: mbps(15),
            downlink_bps: mbps(100),
            base_rtt: DurationNs::from_millis(20),
            max_jitter: DurationNs::from_millis(4),
            jitter_quantum: DEFAULT_JITTER_QUANTUM,
            drop_rate: DropRate::ZERO,
            mid_stream_drop_rate: DropRate::ZERO,
        }
    }

    /// Symmetric institutional fiber profile (ADR 0005):
    /// 1 Gbps downlink, 1 Gbps uplink, 10 ms base RTT, up to 1 ms jitter,
    /// zero baseline packet loss.
    #[must_use]
    pub const fn institutional_fiber() -> Self {
        Self {
            uplink_bps: gbps(1),
            downlink_bps: gbps(1),
            base_rtt: DurationNs::from_millis(10),
            max_jitter: DurationNs::from_millis(1),
            jitter_quantum: DEFAULT_JITTER_QUANTUM,
            drop_rate: DropRate::ZERO,
            mid_stream_drop_rate: DropRate::ZERO,
        }
    }

    /// Mobile / cellular profile (ADR 0005):
    /// 35 Mbps downlink, 8 Mbps uplink, 60 ms base RTT, up to 40 ms jitter,
    /// 1.5% per-leg drop rate, and 1.0% per-chunk mid-stream collapse rate.
    #[must_use]
    pub const fn mobile_cellular() -> Self {
        Self {
            uplink_bps: mbps(8),
            downlink_bps: mbps(35),
            base_rtt: DurationNs::from_millis(60),
            max_jitter: DurationNs::from_millis(40),
            jitter_quantum: DEFAULT_JITTER_QUANTUM,
            drop_rate: DropRate::from_basis_points(150),
            mid_stream_drop_rate: DropRate::from_basis_points(100),
        }
    }

    /// Unlimited-bandwidth, zero-jitter, zero-loss profile with 1 ms RTT
    /// useful for controlled unit tests.
    #[must_use]
    pub const fn ideal() -> Self {
        Self {
            uplink_bps: 0,
            downlink_bps: 0,
            base_rtt: DurationNs::from_millis(1),
            max_jitter: DurationNs::ZERO,
            jitter_quantum: DEFAULT_JITTER_QUANTUM,
            drop_rate: DropRate::ZERO,
            mid_stream_drop_rate: DropRate::ZERO,
        }
    }

    /// Set the uplink bitrate in bits per second (`0` = unlimited).
    #[must_use]
    pub const fn with_uplink_bps(mut self, uplink_bps: u64) -> Self {
        self.uplink_bps = uplink_bps;
        self
    }

    /// Set the downlink bitrate in bits per second (`0` = unlimited).
    #[must_use]
    pub const fn with_downlink_bps(mut self, downlink_bps: u64) -> Self {
        self.downlink_bps = downlink_bps;
        self
    }

    /// Set the base round-trip propagation latency.
    #[must_use]
    pub const fn with_base_rtt(mut self, base_rtt: DurationNs) -> Self {
        self.base_rtt = base_rtt;
        self
    }

    /// Set the maximum per-round-trip jitter.
    #[must_use]
    pub const fn with_max_jitter(mut self, max_jitter: DurationNs) -> Self {
        self.max_jitter = max_jitter;
        self
    }

    /// Set the integer quantization granularity for sampled jitter.
    #[must_use]
    pub const fn with_jitter_quantum(mut self, jitter_quantum: DurationNs) -> Self {
        self.jitter_quantum = jitter_quantum;
        self
    }

    /// Set the per-leg request/response drop probability.
    #[must_use]
    pub const fn with_drop_rate(mut self, drop_rate: DropRate) -> Self {
        self.drop_rate = drop_rate;
        self
    }

    /// Set the per-chunk mid-stream collapse probability.
    #[must_use]
    pub const fn with_mid_stream_drop_rate(mut self, mid_stream_drop_rate: DropRate) -> Self {
        self.mid_stream_drop_rate = mid_stream_drop_rate;
        self
    }
}

/// Simulated 6-hop Tor circuit profile modeling rendezvous setup delay,
/// per-pair circuit reuse, idle expiry, rotation, elevated RTT, and lower
/// per-circuit throughput (ADR 0005).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TorCircuitProfile {
    /// Initial 6-hop rendezvous and circuit-setup delay charged once when
    /// establishing a fresh circuit between a peer pair (defaults to 400 ms
    /// per ADR 0005).
    pub circuit_setup_delay: DurationNs,
    /// Optional added jitter on circuit setup, quantized to
    /// [`Self::jitter_quantum`].
    pub circuit_setup_jitter: DurationNs,
    /// Per-round-trip propagation latency over an established 6-hop circuit
    /// (defaults to 250 ms per ADR 0005).
    pub base_rtt: DurationNs,
    /// Maximum added per-round-trip jitter over an established Tor circuit.
    pub max_jitter: DurationNs,
    /// Quantization step for sampled jitter (defaults to `1 us = 1_000 ns`).
    pub jitter_quantum: DurationNs,
    /// Per-circuit throughput cap in decimal bits per second (defaults to
    /// `16_000_000 bps = 2 MB/s` per ADR 0005; `0` = unlimited).
    pub per_circuit_bps: u64,
    /// Idle duration after which an unused circuit expires and must be rebuilt
    /// on the next call (defaults to 60 s).
    pub idle_expiry: DurationNs,
    /// Optional maximum circuit lifetime before forced rotation (defaults to
    /// `Some(600 s)` = 10 minutes; `None` disables age rotation).
    pub max_lifetime: Option<DurationNs>,
    /// Per-call Tor circuit build/delivery drop probability (maps to
    /// `Unreachable`).
    pub drop_rate: DropRate,
    /// Per-chunk mid-stream Tor circuit collapse probability (maps to
    /// `Unreachable` and tears down the circuit).
    pub mid_stream_drop_rate: DropRate,
}

impl Default for TorCircuitProfile {
    fn default() -> Self {
        Self::standard()
    }
}

impl TorCircuitProfile {
    /// Standard ADR 0005 Tor circuit profile:
    /// 400 ms 6-hop setup (+ up to 50 ms jitter), 250 ms base RTT (+ up to
    /// 30 ms jitter), 2 MB/s (`16 Mbps`) per-circuit cap, 60 s idle expiry,
    /// 10-minute max lifetime, zero baseline drop rate.
    #[must_use]
    pub const fn standard() -> Self {
        Self {
            circuit_setup_delay: DurationNs::from_millis(400),
            circuit_setup_jitter: DurationNs::from_millis(50),
            base_rtt: DurationNs::from_millis(250),
            max_jitter: DurationNs::from_millis(30),
            jitter_quantum: DEFAULT_JITTER_QUANTUM,
            per_circuit_bps: bytes_per_sec(2_000_000),
            idle_expiry: DurationNs::from_secs(60),
            max_lifetime: Some(DurationNs::from_secs(600)),
            drop_rate: DropRate::ZERO,
            mid_stream_drop_rate: DropRate::ZERO,
        }
    }

    /// Set the initial 6-hop circuit-setup delay.
    #[must_use]
    pub const fn with_circuit_setup_delay(mut self, delay: DurationNs) -> Self {
        self.circuit_setup_delay = delay;
        self
    }

    /// Set the maximum added jitter on circuit setup.
    #[must_use]
    pub const fn with_circuit_setup_jitter(mut self, jitter: DurationNs) -> Self {
        self.circuit_setup_jitter = jitter;
        self
    }

    /// Set the per-round-trip latency on an established Tor circuit.
    #[must_use]
    pub const fn with_base_rtt(mut self, base_rtt: DurationNs) -> Self {
        self.base_rtt = base_rtt;
        self
    }

    /// Set the maximum per-round-trip jitter on an established Tor circuit.
    #[must_use]
    pub const fn with_max_jitter(mut self, max_jitter: DurationNs) -> Self {
        self.max_jitter = max_jitter;
        self
    }

    /// Set the integer quantization granularity for sampled jitter.
    #[must_use]
    pub const fn with_jitter_quantum(mut self, jitter_quantum: DurationNs) -> Self {
        self.jitter_quantum = jitter_quantum;
        self
    }

    /// Set the per-circuit throughput cap in decimal bits per second.
    #[must_use]
    pub const fn with_per_circuit_bps(mut self, bps: u64) -> Self {
        self.per_circuit_bps = bps;
        self
    }

    /// Set the idle expiry duration for cached per-pair Tor circuits.
    #[must_use]
    pub const fn with_idle_expiry(mut self, idle_expiry: DurationNs) -> Self {
        self.idle_expiry = idle_expiry;
        self
    }

    /// Set (or disable with `None`) the maximum lifetime before forced circuit
    /// rotation.
    #[must_use]
    pub const fn with_max_lifetime(mut self, max_lifetime: Option<DurationNs>) -> Self {
        self.max_lifetime = max_lifetime;
        self
    }

    /// Set the Tor circuit delivery/setup drop probability.
    #[must_use]
    pub const fn with_drop_rate(mut self, drop_rate: DropRate) -> Self {
        self.drop_rate = drop_rate;
        self
    }

    /// Set the per-chunk mid-stream Tor circuit collapse probability.
    #[must_use]
    pub const fn with_mid_stream_drop_rate(mut self, mid_stream_drop_rate: DropRate) -> Self {
        self.mid_stream_drop_rate = mid_stream_drop_rate;
        self
    }
}

/// High-level network profile for a simulated host or scenario
/// (ADRs 0005, 0006, 0008).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NetworkProfile {
    /// Direct clearnet access link without Tor circuits.
    Direct(LinkProfile),
    /// Tor-only profile over an access link: dials strictly via 6-hop Tor
    /// circuits and accepts inbound connections over simulated onion services
    /// when reachability allows inbound (including across NAT).
    Tor {
        /// Underlying physical access link bounding uplink and downlink.
        access_link: LinkProfile,
        /// 6-hop Tor circuit model parameters.
        circuit: TorCircuitProfile,
    },
    /// Dual-transport profile supporting both direct links and Tor circuits
    /// (for example, Cedar Branch in ADR 0005: public fiber + Tor onion
    /// service).
    Dual {
        /// Direct physical access link parameters.
        access_link: LinkProfile,
        /// 6-hop Tor circuit model parameters.
        circuit: TorCircuitProfile,
        /// When both direct and Tor paths are available to a target peer,
        /// prefer Tor if `true` or direct if `false`.
        prefer_tor: bool,
    },
}

impl Default for NetworkProfile {
    fn default() -> Self {
        Self::home_broadband()
    }
}

impl NetworkProfile {
    /// Direct asymmetric home broadband preset (100 Mbps down / 15 Mbps up,
    /// 20 ms RTT).
    #[must_use]
    pub const fn home_broadband() -> Self {
        Self::Direct(LinkProfile::home_broadband())
    }

    /// Direct institutional fiber preset (1 Gbps symmetric, 10 ms RTT).
    #[must_use]
    pub const fn institutional_fiber() -> Self {
        Self::Direct(LinkProfile::institutional_fiber())
    }

    /// Direct mobile/cellular preset (35 Mbps down / 8 Mbps up, 60 ms RTT,
    /// higher jitter and loss).
    #[must_use]
    pub const fn mobile_cellular() -> Self {
        Self::Direct(LinkProfile::mobile_cellular())
    }

    /// Ideal unlimited-bandwidth direct preset for controlled unit tests.
    #[must_use]
    pub const fn ideal() -> Self {
        Self::Direct(LinkProfile::ideal())
    }

    /// Standard Tor profile over a home broadband access link.
    #[must_use]
    pub const fn tor_default() -> Self {
        Self::Tor {
            access_link: LinkProfile::home_broadband(),
            circuit: TorCircuitProfile::standard(),
        }
    }

    /// Custom Tor-only profile combining `access_link` and `circuit`.
    #[must_use]
    pub const fn tor(access_link: LinkProfile, circuit: TorCircuitProfile) -> Self {
        Self::Tor {
            access_link,
            circuit,
        }
    }

    /// Dual-transport institutional fiber + Tor preset (preferring direct when
    /// both paths exist).
    #[must_use]
    pub const fn dual_fiber_tor() -> Self {
        Self::Dual {
            access_link: LinkProfile::institutional_fiber(),
            circuit: TorCircuitProfile::standard(),
            prefer_tor: false,
        }
    }

    /// Custom dual-transport profile combining `access_link` and `circuit`.
    #[must_use]
    pub const fn dual(
        access_link: LinkProfile,
        circuit: TorCircuitProfile,
        prefer_tor: bool,
    ) -> Self {
        Self::Dual {
            access_link,
            circuit,
            prefer_tor,
        }
    }

    /// Return the underlying physical [`LinkProfile`].
    #[must_use]
    pub const fn access_link(&self) -> LinkProfile {
        match *self {
            Self::Direct(link)
            | Self::Tor {
                access_link: link, ..
            }
            | Self::Dual {
                access_link: link, ..
            } => link,
        }
    }

    /// Return the [`TorCircuitProfile`], if this profile supports Tor.
    #[must_use]
    pub const fn tor_circuit(&self) -> Option<TorCircuitProfile> {
        match *self {
            Self::Direct(_) => None,
            Self::Tor { circuit, .. } | Self::Dual { circuit, .. } => Some(circuit),
        }
    }

    /// Return `true` if a host with this profile can initiate outbound direct
    /// connections.
    #[must_use]
    pub const fn can_dial_direct(&self) -> bool {
        matches!(self, Self::Direct(_) | Self::Dual { .. })
    }

    /// Return `true` if a host with this profile can initiate outbound Tor
    /// circuits.
    #[must_use]
    pub const fn can_dial_tor(&self) -> bool {
        matches!(self, Self::Tor { .. } | Self::Dual { .. })
    }

    /// Return `true` if a host with this profile prefers Tor when both direct
    /// and Tor paths are available.
    #[must_use]
    pub const fn prefers_tor(&self) -> bool {
        match *self {
            Self::Direct(_) => false,
            Self::Tor { .. } => true,
            Self::Dual { prefer_tor, .. } => prefer_tor,
        }
    }

    /// Return `true` if a host with `(self, reachability)` accepts inbound
    /// direct connections according to [`ReachabilityMode::allows_local_endpoint`].
    #[must_use]
    pub const fn accepts_direct_inbound(&self, reachability: ReachabilityMode) -> bool {
        reachability.allows_local_endpoint(TransportKind::Sim)
            && matches!(self, Self::Direct(_) | Self::Dual { .. })
    }

    /// Return `true` if a host with `(self, reachability)` accepts inbound
    /// connections via a simulated Tor onion service according to
    /// [`ReachabilityMode::allows_local_endpoint`].
    #[must_use]
    pub const fn accepts_tor_inbound(&self, reachability: ReachabilityMode) -> bool {
        reachability.allows_local_endpoint(TransportKind::Tor)
            && matches!(self, Self::Tor { .. } | Self::Dual { .. })
    }

    /// Resolve the effective [`ReachabilityMode`] when a host inherits `self`
    /// from a scenario-wide default profile.
    ///
    /// Promotes the default [`ReachabilityMode::PublicDirect`] to
    /// [`ReachabilityMode::TorEnabled`] when `self` supports Tor, while
    /// preserving explicit [`ReachabilityMode::NatRestricted`] outbound-only
    /// behavior.
    #[must_use]
    pub const fn resolve_default_reachability(
        &self,
        reachability: ReachabilityMode,
    ) -> ReachabilityMode {
        if self.can_dial_tor() && matches!(reachability, ReachabilityMode::PublicDirect) {
            ReachabilityMode::TorEnabled
        } else {
            reachability
        }
    }

    /// Derive the default [`NetworkProfile`] from `reachability` when no
    /// explicit host or scenario default profile was configured.
    #[must_use]
    pub const fn default_for_reachability(reachability: ReachabilityMode) -> Self {
        match reachability {
            ReachabilityMode::PublicDirect | ReachabilityMode::NatRestricted => {
                Self::home_broadband()
            }
            ReachabilityMode::TorEnabled => Self::tor_default(),
            _ => Self::home_broadband(),
        }
    }
}

impl fmt::Display for NetworkProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Direct(link) => write!(
                f,
                "direct(down={}bps,up={}bps,rtt={})",
                link.downlink_bps, link.uplink_bps, link.base_rtt
            ),
            Self::Tor {
                access_link,
                circuit,
            } => write!(
                f,
                "tor(down={}bps,up={}bps,setup={},rtt={},cap={}bps)",
                access_link.downlink_bps,
                access_link.uplink_bps,
                circuit.circuit_setup_delay,
                circuit.base_rtt,
                circuit.per_circuit_bps
            ),
            Self::Dual {
                access_link,
                circuit,
                prefer_tor,
            } => write!(
                f,
                "dual(down={}bps,up={}bps,rtt={},tor_setup={},tor_rtt={},prefer_tor={prefer_tor})",
                access_link.downlink_bps,
                access_link.uplink_bps,
                access_link.base_rtt,
                circuit.circuit_setup_delay,
                circuit.base_rtt
            ),
        }
    }
}

/// Selected transport path between a caller host and target host.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ResolvedPath {
    Direct,
    Tor,
}

/// Resolve the path (`Direct` or `Tor`) for a call from `caller` to `target`.
#[must_use]
pub(crate) const fn resolve_path(
    caller_profile: &NetworkProfile,
    target_profile: &NetworkProfile,
    target_reachability: ReachabilityMode,
    required: Option<TransportKind>,
) -> Option<ResolvedPath> {
    let can_direct = caller_profile.can_dial_direct()
        && target_profile.accepts_direct_inbound(target_reachability);
    let can_tor =
        caller_profile.can_dial_tor() && target_profile.accepts_tor_inbound(target_reachability);

    // A signed endpoint fixes the path even between two dual hosts.
    if let Some(kind) = required {
        return match kind {
            TransportKind::DirectTcp if can_direct => Some(ResolvedPath::Direct),
            TransportKind::Tor if can_tor => Some(ResolvedPath::Tor),
            _ => None,
        };
    }

    match (can_direct, can_tor) {
        (true, true) => {
            if caller_profile.prefers_tor() {
                Some(ResolvedPath::Tor)
            } else {
                Some(ResolvedPath::Direct)
            }
        }
        (true, false) => Some(ResolvedPath::Direct),
        (false, true) => Some(ResolvedPath::Tor),
        (false, false) => None,
    }
}

/// Compute exact integer `(forward_one_way, return_one_way)` base propagation
/// delays for a direct path between links `a` and `b`.
///
/// The effective RTT is `(a.base_rtt + b.base_rtt) / 2` and
/// `forward + return == effective_rtt` exactly.
#[must_use]
pub(crate) const fn direct_one_way_base_delays(
    a: LinkProfile,
    b: LinkProfile,
) -> (DurationNs, DurationNs) {
    split_rtt_exact(average_duration(a.base_rtt, b.base_rtt))
}

/// Compute exact integer `(forward_one_way, return_one_way)` base propagation
/// delays for a Tor circuit between profiles `a` and `b`.
#[must_use]
pub(crate) const fn tor_one_way_base_delays(
    a: TorCircuitProfile,
    b: TorCircuitProfile,
) -> (DurationNs, DurationNs) {
    split_rtt_exact(average_duration(a.base_rtt, b.base_rtt))
}

/// Compute the combined maximum jitter per one-way leg and quantization step
/// for two direct links.
#[must_use]
pub(crate) const fn direct_leg_jitter_bounds(
    a: LinkProfile,
    b: LinkProfile,
) -> (DurationNs, DurationNs) {
    let avg_rtt_jitter = average_duration(a.max_jitter, b.max_jitter);
    let leg_max = DurationNs::from_nanos(avg_rtt_jitter.as_nanos() / 2);
    let quantum = min_nonzero_duration(a.jitter_quantum, b.jitter_quantum);
    (leg_max, quantum)
}

/// Compute the combined maximum jitter per one-way leg and quantization step
/// for a Tor circuit.
#[must_use]
pub(crate) const fn tor_leg_jitter_bounds(
    a: TorCircuitProfile,
    b: TorCircuitProfile,
) -> (DurationNs, DurationNs) {
    let avg_rtt_jitter = average_duration(a.max_jitter, b.max_jitter);
    let leg_max = DurationNs::from_nanos(avg_rtt_jitter.as_nanos() / 2);
    let quantum = min_nonzero_duration(a.jitter_quantum, b.jitter_quantum);
    (leg_max, quantum)
}

/// Compute combined base setup delay, setup jitter bound, and quantum for a
/// 6-hop Tor circuit between `a` and `b`.
#[must_use]
pub(crate) const fn tor_setup_bounds(
    a: TorCircuitProfile,
    b: TorCircuitProfile,
) -> (DurationNs, DurationNs, DurationNs) {
    let base = average_duration(a.circuit_setup_delay, b.circuit_setup_delay);
    let jitter = average_duration(a.circuit_setup_jitter, b.circuit_setup_jitter);
    let quantum = min_nonzero_duration(a.jitter_quantum, b.jitter_quantum);
    (base, jitter, quantum)
}

/// Compute the effective bottleneck per-circuit bitrate in bits/sec for a Tor
/// circuit between `a` and `b` (`0` = unlimited).
#[must_use]
pub(crate) const fn effective_tor_circuit_bps(a: TorCircuitProfile, b: TorCircuitProfile) -> u64 {
    match (a.per_circuit_bps, b.per_circuit_bps) {
        (0, other) | (other, 0) => other,
        (x, y) if x <= y => x,
        (_, y) => y,
    }
}

/// Sample quantized integer jitter in `0..=max_jitter` (rounded down to an
/// exact multiple of `quantum` when `quantum > 0`) from `rng`.
///
/// Consumes zero RNG state when `max_jitter == DurationNs::ZERO`.
#[must_use]
pub(crate) fn sample_quantized_jitter(
    max_jitter: DurationNs,
    quantum: DurationNs,
    rng: &mut impl DeterministicRng,
) -> DurationNs {
    let max_ns = max_jitter.as_nanos();
    if max_ns == 0 {
        return DurationNs::ZERO;
    }
    let q_ns = quantum.as_nanos();
    if q_ns <= 1 {
        return DurationNs::from_nanos(rng.gen_range_inclusive_u64(0, max_ns));
    }
    let steps = max_ns / q_ns;
    if steps == 0 {
        return DurationNs::ZERO;
    }
    let drawn = rng.gen_range_inclusive_u64(0, steps);
    DurationNs::from_nanos(drawn.saturating_mul(q_ns))
}

const fn average_duration(a: DurationNs, b: DurationNs) -> DurationNs {
    let sum = (a.as_nanos() as u128) + (b.as_nanos() as u128);
    DurationNs::from_nanos((sum / 2) as u64)
}

const fn split_rtt_exact(rtt: DurationNs) -> (DurationNs, DurationNs) {
    let forward = rtt.as_nanos() / 2;
    let ret = rtt.as_nanos() - forward;
    (DurationNs::from_nanos(forward), DurationNs::from_nanos(ret))
}

const fn min_nonzero_duration(a: DurationNs, b: DurationNs) -> DurationNs {
    match (a.as_nanos(), b.as_nanos()) {
        (0, other) | (other, 0) => DurationNs::from_nanos(other),
        (x, y) if x <= y => DurationNs::from_nanos(x),
        (_, y) => DurationNs::from_nanos(y),
    }
}
