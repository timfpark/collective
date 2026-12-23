//! Seeded, portable deterministic randomness backed by pinned ChaCha20.
//!
//! Core host code never reads OS entropy directly. Simulated hosts receive
//! domain-separated ChaCha20 sub-streams derived from
//! `(master_seed, host_id, subsystem_tag)` so an extra draw in one subsystem or
//! host never perturbs another (ADR 0005).

use std::fmt;
use std::sync::Arc;

use crate::clock::DurationNs;

const DOMAIN_ROOT_U64: &[u8] = b"collective-runtime:chacha20-root-u64:v1";
const DOMAIN_SCOPE: &[u8] = b"collective-runtime:rng-scope:v1";
const DOMAIN_SUBSTREAM: &[u8] = b"collective-runtime:rng-substream:v1";
const DOMAIN_CRYPTO_STREAM: &[u8] = b"collective-runtime:rng-crypto-stream:v1";
const DOMAIN_HOST_SUBSYSTEM: &[u8] = b"collective-runtime:rng-host-subsystem:v1";

/// Runtime-neutral deterministic pseudorandom generator contract.
///
/// All range and probability helpers use exact integer arithmetic with zero
/// floating-point operations so output is bit-for-bit identical across CPUs.
pub trait DeterministicRng: Send {
    /// Draw the next 64-bit pseudorandom word.
    fn next_u64(&mut self) -> u64;

    /// Fill `dest` with pseudorandom bytes.
    fn fill_bytes(&mut self, dest: &mut [u8]);

    /// Draw the next 32-bit pseudorandom word.
    fn next_u32(&mut self) -> u32 {
        self.next_u64() as u32
    }

    /// Draw a uniform integer in `0..upper` using unbiased integer rejection
    /// sampling (zero floating-point math).
    ///
    /// # Panics
    ///
    /// Panics if `upper == 0`.
    fn next_u64_below(&mut self, upper: u64) -> u64 {
        assert!(upper > 0, "upper bound must be greater than zero");
        if upper == 1 {
            return 0;
        }
        // threshold = 2^64 mod upper; rejecting values below threshold leaves
        // an exact multiple of `upper` outcomes.
        let threshold = upper.wrapping_neg() % upper;
        loop {
            let value = self.next_u64();
            if value >= threshold {
                return value % upper;
            }
        }
    }

    /// Draw a uniform integer in `start..end_exclusive`.
    ///
    /// # Panics
    ///
    /// Panics if `start >= end_exclusive`.
    fn gen_range_u64(&mut self, start: u64, end_exclusive: u64) -> u64 {
        assert!(
            start < end_exclusive,
            "range start ({start}) must be strictly less than end ({end_exclusive})"
        );
        start + self.next_u64_below(end_exclusive - start)
    }

    /// Draw a uniform integer in `start..=end_inclusive`.
    ///
    /// # Panics
    ///
    /// Panics if `start > end_inclusive`.
    fn gen_range_inclusive_u64(&mut self, start: u64, end_inclusive: u64) -> u64 {
        assert!(
            start <= end_inclusive,
            "range start ({start}) must be <= end ({end_inclusive})"
        );
        if start == 0 && end_inclusive == u64::MAX {
            return self.next_u64();
        }
        start + self.next_u64_below((end_inclusive - start) + 1)
    }

    /// Draw a uniform `usize` in `start..end_exclusive` using 64-bit draws for
    /// 32-bit/64-bit portability.
    ///
    /// # Panics
    ///
    /// Panics if `start >= end_exclusive` or the range exceeds `u64::MAX`.
    fn gen_range_usize(&mut self, start: usize, end_exclusive: usize) -> usize {
        assert!(
            start < end_exclusive,
            "range start ({start}) must be strictly less than end ({end_exclusive})"
        );
        let span = u64::try_from(end_exclusive - start).expect("usize span fits in u64");
        let offset = usize::try_from(self.next_u64_below(span)).expect("offset fits in usize");
        start + offset
    }

    /// Draw a uniform [`DurationNs`] in `min..=max_inclusive` with exact
    /// nanosecond granularity.
    ///
    /// # Panics
    ///
    /// Panics if `min > max_inclusive`.
    fn gen_duration_ns(&mut self, min: DurationNs, max_inclusive: DurationNs) -> DurationNs {
        DurationNs::from_nanos(
            self.gen_range_inclusive_u64(min.as_nanos(), max_inclusive.as_nanos()),
        )
    }

    /// Return `true` with exact rational probability `numerator / denominator`
    /// without floating-point drift.
    ///
    /// # Panics
    ///
    /// Panics if `denominator == 0` or `numerator > denominator`.
    fn gen_bool_ratio(&mut self, numerator: u64, denominator: u64) -> bool {
        assert!(denominator > 0, "denominator must be greater than zero");
        assert!(
            numerator <= denominator,
            "numerator ({numerator}) must be <= denominator ({denominator})"
        );
        if numerator == 0 {
            return false;
        }
        if numerator == denominator {
            return true;
        }
        self.next_u64_below(denominator) < numerator
    }
}

/// Extension helpers for [`DeterministicRng`] requiring generic parameters
/// (kept separate so [`DeterministicRng`] stays object-safe).
pub trait DeterministicRngExt: DeterministicRng {
    /// Fill and return a fixed-size byte array.
    fn fill_array<const N: usize>(&mut self) -> [u8; N] {
        let mut out = [0u8; N];
        self.fill_bytes(&mut out);
        out
    }

    /// Deterministically shuffle `slice` in place using Fisher-Yates with exact
    /// 64-bit integer draws.
    fn shuffle<T>(&mut self, slice: &mut [T]) {
        if slice.len() <= 1 {
            return;
        }
        for i in (1..slice.len()).rev() {
            let j = self.gen_range_usize(0, i + 1);
            slice.swap(i, j);
        }
    }
}

impl<R: DeterministicRng + ?Sized> DeterministicRngExt for R {}

/// Marker supertrait for cryptographically suitable random streams compatible
/// with [`rand_core::CryptoRng`].
///
/// In simulation this is backed by a domain-separated ChaCha20 stream so
/// generated keys and nonces repeat identically from one seed; on real hosts
/// `collective-tokio` supplies an OS-entropy-backed implementation.
pub trait CryptoRng: DeterministicRng {}

/// Concrete sized wrapper around a boxed [`DeterministicRng`] stream.
pub struct RngStream {
    inner: Box<dyn DeterministicRng>,
}

impl RngStream {
    /// Wrap any [`DeterministicRng`] implementation.
    #[must_use]
    pub fn new(inner: Box<dyn DeterministicRng>) -> Self {
        Self { inner }
    }
}

impl fmt::Debug for RngStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RngStream").finish_non_exhaustive()
    }
}

impl DeterministicRng for RngStream {
    fn next_u64(&mut self) -> u64 {
        self.inner.next_u64()
    }

    fn fill_bytes(&mut self, dest: &mut [u8]) {
        self.inner.fill_bytes(dest);
    }

    fn next_u32(&mut self) -> u32 {
        self.inner.next_u32()
    }
}

impl rand_core::RngCore for RngStream {
    fn next_u32(&mut self) -> u32 {
        DeterministicRng::next_u32(self)
    }

    fn next_u64(&mut self) -> u64 {
        DeterministicRng::next_u64(self)
    }

    fn fill_bytes(&mut self, dst: &mut [u8]) {
        DeterministicRng::fill_bytes(self, dst);
    }
}

/// Concrete sized wrapper around a boxed [`CryptoRng`] stream that implements
/// both [`DeterministicRng`] / [`CryptoRng`] and [`rand_core::RngCore`] +
/// [`rand_core::CryptoRng`].
pub struct CryptoRngStream {
    inner: Box<dyn CryptoRng>,
}

impl CryptoRngStream {
    /// Wrap any [`CryptoRng`] implementation.
    #[must_use]
    pub fn new(inner: Box<dyn CryptoRng>) -> Self {
        Self { inner }
    }
}

impl fmt::Debug for CryptoRngStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CryptoRngStream").finish_non_exhaustive()
    }
}

impl DeterministicRng for CryptoRngStream {
    fn next_u64(&mut self) -> u64 {
        self.inner.next_u64()
    }

    fn fill_bytes(&mut self, dest: &mut [u8]) {
        self.inner.fill_bytes(dest);
    }

    fn next_u32(&mut self) -> u32 {
        self.inner.next_u32()
    }
}

impl CryptoRng for CryptoRngStream {}

impl rand_core::RngCore for CryptoRngStream {
    fn next_u32(&mut self) -> u32 {
        DeterministicRng::next_u32(self)
    }

    fn next_u64(&mut self) -> u64 {
        DeterministicRng::next_u64(self)
    }

    fn fill_bytes(&mut self, dst: &mut [u8]) {
        DeterministicRng::fill_bytes(self, dst);
    }
}

impl rand_core::CryptoRng for CryptoRngStream {}

/// Runtime-neutral factory for scoped pseudorandom and cryptographic streams.
///
/// Sub-stream derivation takes `&self` so drawing from one subsystem stream
/// never perturbs another host or subsystem.
pub trait RngSource: Send + Sync {
    /// Derive an independent protocol pseudorandom stream for `tag`.
    fn substream(&self, tag: &str) -> RngStream;

    /// Derive an independent [`rand_core::CryptoRng`]-compatible stream for
    /// `tag` (domain-separated from [`RngSource::substream`]).
    fn crypto_stream(&self, tag: &str) -> CryptoRngStream;

    /// Derive a child [`RngSource`] scoped to `tag` (for example, per host or
    /// per component).
    fn scope(&self, tag: &str) -> Box<dyn RngSource>;
}

impl<S: RngSource + ?Sized> RngSource for &S {
    fn substream(&self, tag: &str) -> RngStream {
        (**self).substream(tag)
    }

    fn crypto_stream(&self, tag: &str) -> CryptoRngStream {
        (**self).crypto_stream(tag)
    }

    fn scope(&self, tag: &str) -> Box<dyn RngSource> {
        (**self).scope(tag)
    }
}

impl<S: RngSource + ?Sized> RngSource for Box<S> {
    fn substream(&self, tag: &str) -> RngStream {
        (**self).substream(tag)
    }

    fn crypto_stream(&self, tag: &str) -> CryptoRngStream {
        (**self).crypto_stream(tag)
    }

    fn scope(&self, tag: &str) -> Box<dyn RngSource> {
        (**self).scope(tag)
    }
}

impl<S: RngSource + ?Sized> RngSource for Arc<S> {
    fn substream(&self, tag: &str) -> RngStream {
        (**self).substream(tag)
    }

    fn crypto_stream(&self, tag: &str) -> CryptoRngStream {
        (**self).crypto_stream(tag)
    }

    fn scope(&self, tag: &str) -> Box<dyn RngSource> {
        (**self).scope(tag)
    }
}

/// Pinned, portable pure-Rust ChaCha20 pseudorandom number generator.
///
/// Uses the 20-round ChaCha20 block function (RFC 8439 quarter-round) with a
/// 256-bit key, 64-bit little-endian block counter, and 64-bit stream ID.
/// Output is invariant across CPU architectures, endianness, and dependency
/// versions.
#[derive(Clone)]
pub struct ChaCha20Rng {
    seed: [u8; 32],
    key: [u32; 8],
    stream: [u32; 2],
    block_counter: u64,
    buffer: [u8; 64],
    buffer_pos: usize,
}

impl fmt::Debug for ChaCha20Rng {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChaCha20Rng")
            .field("block_counter", &self.block_counter)
            .field("buffer_pos", &self.buffer_pos)
            .finish_non_exhaustive()
    }
}

impl ChaCha20Rng {
    /// Construct a [`ChaCha20Rng`] directly from a 256-bit seed.
    #[must_use]
    pub fn from_seed(seed: [u8; 32]) -> Self {
        let mut key = [0u32; 8];
        for (i, chunk) in seed.chunks_exact(4).enumerate() {
            key[i] = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        }
        Self {
            seed,
            key,
            stream: [0, 0],
            block_counter: 0,
            buffer: [0u8; 64],
            buffer_pos: 64,
        }
    }

    /// Construct a [`ChaCha20Rng`] from a 64-bit scenario seed via
    /// domain-separated SHA-256 expansion.
    #[must_use]
    pub fn from_seed_u64(seed: u64) -> Self {
        let seed_bytes = seed.to_le_bytes();
        let key = derive_key_raw(DOMAIN_ROOT_U64, &[&seed_bytes]);
        Self::from_seed(key)
    }

    /// Derive a scoped [`ChaCha20Rng`] directly from
    /// `(master_seed, host_id, subsystem_tag)` (ADR 0005).
    #[must_use]
    pub fn for_host_subsystem(master_seed: u64, host_id: &[u8], subsystem_tag: &str) -> Self {
        let seed_bytes = master_seed.to_le_bytes();
        let key = derive_key_raw(
            DOMAIN_HOST_SUBSYSTEM,
            &[&seed_bytes, host_id, subsystem_tag.as_bytes()],
        );
        Self::from_seed(key)
    }

    /// Derive an independent child [`ChaCha20Rng`] keyed by `tag`.
    ///
    /// Takes `&self` without advancing or reading the current stream offset, so
    /// draws from `self` or sibling sub-streams never perturb this child.
    #[must_use]
    pub fn derive_substream(&self, tag: &str) -> Self {
        let child_key = derive_key_raw(DOMAIN_SUBSTREAM, &[&self.seed, tag.as_bytes()]);
        Self::from_seed(child_key)
    }

    /// Derive an independent cryptographic sub-stream keyed by `tag`, using a
    /// distinct domain separator from [`Self::derive_substream`].
    #[must_use]
    pub fn derive_crypto_stream(&self, tag: &str) -> Self {
        let child_key = derive_key_raw(DOMAIN_CRYPTO_STREAM, &[&self.seed, tag.as_bytes()]);
        Self::from_seed(child_key)
    }

    /// Return the number of 64-byte ChaCha20 blocks generated so far.
    #[must_use]
    pub const fn block_counter(&self) -> u64 {
        self.block_counter
    }

    fn refill(&mut self) {
        let counter_lo = self.block_counter as u32;
        let counter_hi = (self.block_counter >> 32) as u32;
        self.buffer = chacha20_block(
            &self.key,
            [counter_lo, counter_hi, self.stream[0], self.stream[1]],
        );
        self.block_counter = self
            .block_counter
            .checked_add(1)
            .expect("ChaCha20 block counter exhausted");
        self.buffer_pos = 0;
    }
}

impl DeterministicRng for ChaCha20Rng {
    fn next_u64(&mut self) -> u64 {
        let mut bytes = [0u8; 8];
        self.fill_bytes(&mut bytes);
        u64::from_le_bytes(bytes)
    }

    fn next_u32(&mut self) -> u32 {
        let mut bytes = [0u8; 4];
        self.fill_bytes(&mut bytes);
        u32::from_le_bytes(bytes)
    }

    fn fill_bytes(&mut self, mut dest: &mut [u8]) {
        while !dest.is_empty() {
            if self.buffer_pos >= self.buffer.len() {
                self.refill();
            }
            let available = self.buffer.len() - self.buffer_pos;
            let take = available.min(dest.len());
            dest[..take].copy_from_slice(&self.buffer[self.buffer_pos..self.buffer_pos + take]);
            self.buffer_pos += take;
            dest = &mut dest[take..];
        }
    }
}

impl CryptoRng for ChaCha20Rng {}

impl rand_core::RngCore for ChaCha20Rng {
    fn next_u32(&mut self) -> u32 {
        DeterministicRng::next_u32(self)
    }

    fn next_u64(&mut self) -> u64 {
        DeterministicRng::next_u64(self)
    }

    fn fill_bytes(&mut self, dst: &mut [u8]) {
        DeterministicRng::fill_bytes(self, dst);
    }
}

impl rand_core::CryptoRng for ChaCha20Rng {}

/// Deterministic [`RngSource`] backed by domain-separated [`ChaCha20Rng`]
/// sub-streams.
#[derive(Clone)]
pub struct ChaCha20RngSource {
    root_key: [u8; 32],
}

impl fmt::Debug for ChaCha20RngSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChaCha20RngSource").finish_non_exhaustive()
    }
}

impl ChaCha20RngSource {
    /// Create a root source from a 64-bit scenario seed.
    #[must_use]
    pub fn new(master_seed: u64) -> Self {
        let seed_bytes = master_seed.to_le_bytes();
        Self {
            root_key: derive_key_raw(DOMAIN_ROOT_U64, &[&seed_bytes]),
        }
    }

    /// Create a root source directly from a 256-bit key.
    #[must_use]
    pub const fn from_seed(seed: [u8; 32]) -> Self {
        Self { root_key: seed }
    }

    /// Derive a per-host child source from `(master_seed, host_id)`.
    #[must_use]
    pub fn for_host(master_seed: u64, host_id: u64) -> Self {
        Self::for_host_bytes(master_seed, &host_id.to_le_bytes())
    }

    /// Derive a per-host child source from `(master_seed, host_id_bytes)`.
    #[must_use]
    pub fn for_host_bytes(master_seed: u64, host_id: &[u8]) -> Self {
        let root = Self::new(master_seed);
        Self {
            root_key: derive_key_raw(DOMAIN_SCOPE, &[&root.root_key, b"host", host_id]),
        }
    }

    /// Derive a typed child [`ChaCha20RngSource`] scoped to `tag`.
    #[must_use]
    pub fn derive_scope(&self, tag: &str) -> Self {
        Self {
            root_key: derive_key_raw(DOMAIN_SCOPE, &[&self.root_key, tag.as_bytes()]),
        }
    }

    /// Derive a concrete [`ChaCha20Rng`] protocol sub-stream for `tag`.
    #[must_use]
    pub fn derive_chacha(&self, tag: &str) -> ChaCha20Rng {
        let key = derive_key_raw(DOMAIN_SUBSTREAM, &[&self.root_key, tag.as_bytes()]);
        ChaCha20Rng::from_seed(key)
    }

    /// Derive a concrete [`ChaCha20Rng`] cryptographic stream for `tag`.
    #[must_use]
    pub fn derive_crypto_chacha(&self, tag: &str) -> ChaCha20Rng {
        let key = derive_key_raw(DOMAIN_CRYPTO_STREAM, &[&self.root_key, tag.as_bytes()]);
        ChaCha20Rng::from_seed(key)
    }
}

impl RngSource for ChaCha20RngSource {
    fn substream(&self, tag: &str) -> RngStream {
        RngStream::new(Box::new(self.derive_chacha(tag)))
    }

    fn crypto_stream(&self, tag: &str) -> CryptoRngStream {
        CryptoRngStream::new(Box::new(self.derive_crypto_chacha(tag)))
    }

    fn scope(&self, tag: &str) -> Box<dyn RngSource> {
        Box::new(self.derive_scope(tag))
    }
}

/// Core 20-round ChaCha20 block function (RFC 8439 Section 2.3).
///
/// `input` fills state words 12..16 (for RFC 8439 IETF vectors:
/// `[counter, nonce0, nonce1, nonce2]`; for 64-bit counter + 64-bit stream:
/// `[counter_lo, counter_hi, stream_lo, stream_hi]`).
pub(crate) fn chacha20_block(key: &[u32; 8], input: [u32; 4]) -> [u8; 64] {
    const CONSTANTS: [u32; 4] = [0x6170_7865, 0x3320_646e, 0x7962_2d32, 0x6b20_6574];

    let initial: [u32; 16] = [
        CONSTANTS[0],
        CONSTANTS[1],
        CONSTANTS[2],
        CONSTANTS[3],
        key[0],
        key[1],
        key[2],
        key[3],
        key[4],
        key[5],
        key[6],
        key[7],
        input[0],
        input[1],
        input[2],
        input[3],
    ];

    let mut state = initial;
    for _ in 0..10 {
        // Column rounds
        quarter_round(&mut state, 0, 4, 8, 12);
        quarter_round(&mut state, 1, 5, 9, 13);
        quarter_round(&mut state, 2, 6, 10, 14);
        quarter_round(&mut state, 3, 7, 11, 15);
        // Diagonal rounds
        quarter_round(&mut state, 0, 5, 10, 15);
        quarter_round(&mut state, 1, 6, 11, 12);
        quarter_round(&mut state, 2, 7, 8, 13);
        quarter_round(&mut state, 3, 4, 9, 14);
    }

    let mut out = [0u8; 64];
    for i in 0..16 {
        let word = state[i].wrapping_add(initial[i]).to_le_bytes();
        out[i * 4..i * 4 + 4].copy_from_slice(&word);
    }
    out
}

#[inline]
fn quarter_round(state: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    state[a] = state[a].wrapping_add(state[b]);
    state[d] ^= state[a];
    state[d] = state[d].rotate_left(16);

    state[c] = state[c].wrapping_add(state[d]);
    state[b] ^= state[c];
    state[b] = state[b].rotate_left(12);

    state[a] = state[a].wrapping_add(state[b]);
    state[d] ^= state[a];
    state[d] = state[d].rotate_left(8);

    state[c] = state[c].wrapping_add(state[d]);
    state[b] ^= state[c];
    state[b] = state[b].rotate_left(7);
}

/// Length-prefixed injective SHA-256 key derivation preventing concatenation
/// ambiguity across arbitrary domain and tag boundaries.
fn derive_key_raw(domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(&(domain.len() as u64).to_le_bytes());
    hasher.update(domain);
    hasher.update(&(parts.len() as u64).to_le_bytes());
    for part in parts {
        hasher.update(&(part.len() as u64).to_le_bytes());
        hasher.update(part);
    }
    hasher.finalize()
}

/// Minimal FIPS 180-4 SHA-256 implementation for internal domain-separated key
/// derivation without external dependencies.
pub(crate) struct Sha256 {
    state: [u32; 8],
    buf: [u8; 64],
    buf_len: usize,
    total_bits: u64,
}

impl Sha256 {
    const INIT: [u32; 8] = [
        0x6a09_e667,
        0xbb67_ae85,
        0x3c6e_f372,
        0xa54f_f53a,
        0x510e_527f,
        0x9b05_688c,
        0x1f83_d9ab,
        0x5be0_cd19,
    ];

    const K: [u32; 64] = [
        0x428a_2f98,
        0x7137_4491,
        0xb5c0_fbcf,
        0xe9b5_dba5,
        0x3956_c25b,
        0x59f1_11f1,
        0x923f_82a4,
        0xab1c_5ed5,
        0xd807_aa98,
        0x1283_5b01,
        0x2431_85be,
        0x550c_7dc3,
        0x72be_5d74,
        0x80de_b1fe,
        0x9bdc_06a7,
        0xc19b_f174,
        0xe49b_69c1,
        0xefbe_4786,
        0x0fc1_9dc6,
        0x240c_a1cc,
        0x2de9_2c6f,
        0x4a74_84aa,
        0x5cb0_a9dc,
        0x76f9_88da,
        0x983e_5152,
        0xa831_c66d,
        0xb003_27c8,
        0xbf59_7fc7,
        0xc6e0_0bf3,
        0xd5a7_9147,
        0x06ca_6351,
        0x1429_2967,
        0x27b7_0a85,
        0x2e1b_2138,
        0x4d2c_6dfc,
        0x5338_0d13,
        0x650a_7354,
        0x766a_0abb,
        0x81c2_c92e,
        0x9272_2c85,
        0xa2bf_e8a1,
        0xa81a_664b,
        0xc24b_8b70,
        0xc76c_51a3,
        0xd192_e819,
        0xd699_0624,
        0xf40e_3585,
        0x106a_a070,
        0x19a4_c116,
        0x1e37_6c08,
        0x2748_774c,
        0x34b0_bcb5,
        0x391c_0cb3,
        0x4ed8_aa4a,
        0x5b9c_ca4f,
        0x682e_6ff3,
        0x748f_82ee,
        0x78a5_636f,
        0x84c8_7814,
        0x8cc7_0208,
        0x90be_fffa,
        0xa450_6ceb,
        0xbef9_a3f7,
        0xc671_78f2,
    ];

    pub(crate) fn new() -> Self {
        Self {
            state: Self::INIT,
            buf: [0u8; 64],
            buf_len: 0,
            total_bits: 0,
        }
    }

    pub(crate) fn update(&mut self, mut data: &[u8]) {
        self.total_bits = self
            .total_bits
            .checked_add(
                (data.len() as u64)
                    .checked_mul(8)
                    .expect("SHA-256 bit overflow"),
            )
            .expect("SHA-256 length overflow");

        if self.buf_len > 0 {
            let need = 64 - self.buf_len;
            let take = need.min(data.len());
            self.buf[self.buf_len..self.buf_len + take].copy_from_slice(&data[..take]);
            self.buf_len += take;
            data = &data[take..];
            if self.buf_len == 64 {
                let block = self.buf;
                self.compress(&block);
                self.buf_len = 0;
            }
        }

        while data.len() >= 64 {
            let mut block = [0u8; 64];
            block.copy_from_slice(&data[..64]);
            self.compress(&block);
            data = &data[64..];
        }

        if !data.is_empty() {
            self.buf[..data.len()].copy_from_slice(data);
            self.buf_len = data.len();
        }
    }

    pub(crate) fn finalize(mut self) -> [u8; 32] {
        self.buf[self.buf_len] = 0x80;
        self.buf_len += 1;
        if self.buf_len > 56 {
            self.buf[self.buf_len..64].fill(0);
            let block = self.buf;
            self.compress(&block);
            self.buf_len = 0;
        }
        self.buf[self.buf_len..56].fill(0);
        self.buf[56..64].copy_from_slice(&self.total_bits.to_be_bytes());
        let block = self.buf;
        self.compress(&block);

        let mut out = [0u8; 32];
        for (i, word) in self.state.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
        }
        out
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut w = [0u32; 64];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }
        for i in 16..64 {
            let s0 = w[i - 15].rotate_right(7) ^ w[i - 15].rotate_right(18) ^ (w[i - 15] >> 3);
            let s1 = w[i - 2].rotate_right(17) ^ w[i - 2].rotate_right(19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16]
                .wrapping_add(s0)
                .wrapping_add(w[i - 7])
                .wrapping_add(s1);
        }

        let [mut a, mut b, mut c, mut d, mut e, mut f, mut g, mut h] = self.state;
        for (k_i, w_i) in Self::K.iter().zip(w.iter()) {
            let s1 = e.rotate_right(6) ^ e.rotate_right(11) ^ e.rotate_right(25);
            let ch = (e & f) ^ ((!e) & g);
            let temp1 = h
                .wrapping_add(s1)
                .wrapping_add(ch)
                .wrapping_add(*k_i)
                .wrapping_add(*w_i);
            let s0 = a.rotate_right(2) ^ a.rotate_right(13) ^ a.rotate_right(22);
            let maj = (a & b) ^ (a & c) ^ (b & c);
            let temp2 = s0.wrapping_add(maj);

            h = g;
            g = f;
            f = e;
            e = d.wrapping_add(temp1);
            d = c;
            c = b;
            b = a;
            a = temp1.wrapping_add(temp2);
        }

        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
        self.state[4] = self.state[4].wrapping_add(e);
        self.state[5] = self.state[5].wrapping_add(f);
        self.state[6] = self.state[6].wrapping_add(g);
        self.state[7] = self.state[7].wrapping_add(h);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chacha20_block_matches_rfc_8439_section_2_3_2_vector() {
        let key_bytes: [u8; 32] = [
            0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d,
            0x0e, 0x0f, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b,
            0x1c, 0x1d, 0x1e, 0x1f,
        ];
        let mut key = [0u32; 8];
        for (i, chunk) in key_bytes.chunks_exact(4).enumerate() {
            key[i] = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        }
        // Counter = 1, nonce = 00:00:00:09:00:00:00:4a:00:00:00:00
        let input = [1u32, 0x0900_0000, 0x4a00_0000, 0x0000_0000];
        let block = chacha20_block(&key, input);

        let expected: [u8; 64] = [
            0x10, 0xf1, 0xe7, 0xe4, 0xd1, 0x3b, 0x59, 0x15, 0x50, 0x0f, 0xdd, 0x1f, 0xa3, 0x20,
            0x71, 0xc4, 0xc7, 0xd1, 0xf4, 0xc7, 0x33, 0xc0, 0x68, 0x03, 0x04, 0x22, 0xaa, 0x9a,
            0xc3, 0xd4, 0x6c, 0x4e, 0xd2, 0x82, 0x64, 0x46, 0x07, 0x9f, 0xaa, 0x09, 0x14, 0xc2,
            0xd7, 0x05, 0xd9, 0x8b, 0x02, 0xa2, 0xb5, 0x12, 0x9c, 0xd1, 0xde, 0x16, 0x4e, 0xb9,
            0xcb, 0xd0, 0x83, 0xe8, 0xa2, 0x50, 0x3c, 0x4e,
        ];
        assert_eq!(block, expected);
    }

    #[test]
    fn sha256_matches_fips_180_4_vectors() {
        let mut h_empty = Sha256::new();
        h_empty.update(b"");
        assert_eq!(
            h_empty.finalize(),
            [
                0xe3, 0xb0, 0xc4, 0x42, 0x98, 0xfc, 0x1c, 0x14, 0x9a, 0xfb, 0xf4, 0xc8, 0x99, 0x6f,
                0xb9, 0x24, 0x27, 0xae, 0x41, 0xe4, 0x64, 0x9b, 0x93, 0x4c, 0xa4, 0x95, 0x99, 0x1b,
                0x78, 0x52, 0xb8, 0x55,
            ]
        );

        let mut h_abc = Sha256::new();
        h_abc.update(b"abc");
        assert_eq!(
            h_abc.finalize(),
            [
                0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea, 0x41, 0x41, 0x40, 0xde, 0x5d, 0xae,
                0x22, 0x23, 0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c, 0xb4, 0x10, 0xff, 0x61,
                0xf2, 0x00, 0x15, 0xad,
            ]
        );

        // Two-block message (56 bytes, forces padding into second block).
        let msg = b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq";
        let mut h_two_block = Sha256::new();
        h_two_block.update(&msg[..17]);
        h_two_block.update(&msg[17..]);
        assert_eq!(
            h_two_block.finalize(),
            [
                0x24, 0x8d, 0x6a, 0x61, 0xd2, 0x06, 0x38, 0xb8, 0xe5, 0xc0, 0x26, 0x93, 0x0c, 0x3e,
                0x60, 0x39, 0xa3, 0x3c, 0xe4, 0x59, 0x64, 0xff, 0x21, 0x67, 0xf6, 0xec, 0xed, 0xd4,
                0x19, 0xdb, 0x06, 0xc1,
            ]
        );
    }
}
