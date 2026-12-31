//! Byte-stream policies, independent of files, object IDs and edit history.
//! A v1 cut includes the byte just consumed. Reset all state at a cut, never
//! at a buffer boundary. EOF emits the nonempty remainder without merging it.

use collective_fs::draft::file::MAX_DATA_BYTES;

use super::Error;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Algorithm {
    Fixed,
    Gear,
    Rabin,
}

impl Algorithm {
    pub fn name(self) -> &'static str {
        match self {
            Self::Fixed => "fixed",
            Self::Gear => "fastcdc-gear",
            Self::Rabin => "rabin64",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Policy {
    pub(in crate::filesystem::corpus) algorithm: Algorithm,
    pub(in crate::filesystem::corpus) min: usize,
    pub(in crate::filesystem::corpus) target: usize,
    pub(in crate::filesystem::corpus) max: usize,
}

#[derive(Default, Debug, PartialEq, Eq)]
pub struct Scan {
    pub lengths: Vec<usize>,
    pub bytes_scanned: usize,
    pub forced_cuts: usize,
}

impl Policy {
    pub fn new(algorithm: Algorithm, min: usize, target: usize, max: usize) -> Result<Self, Error> {
        if min < WINDOW
            || !(min..=max).contains(&target)
            || !target.is_power_of_two()
            || max > MAX_DATA_BYTES
        {
            return Err(format!("invalid chunk bounds {min}/{target}/{max}").into());
        }
        Ok(Self {
            algorithm,
            min,
            target,
            max,
        })
    }

    pub fn id(self) -> String {
        format!(
            "public-flat-v0-{}-{}-{}-{}-v1",
            self.algorithm.name(),
            self.min,
            self.target,
            self.max
        )
    }

    pub fn target(self) -> usize {
        self.target
    }

    /// Keep only the rolling window and the emitted lengths. In particular,
    /// don't stop counting at the flat writer's part limit.
    pub fn scan(self, buffers: impl IntoIterator<Item = impl AsRef<[u8]>>) -> Scan {
        let mut cutter = self.cutter();
        for buffer in buffers {
            cutter.feed(buffer.as_ref());
        }
        cutter.finish()
    }

    pub fn cutter(self) -> Cutter {
        Cutter {
            policy: self,
            scan: Scan::default(),
            len: 0,
            hash: 0,
            window: [0; WINDOW],
        }
    }
}

pub struct Cutter {
    policy: Policy,
    scan: Scan,
    len: usize,
    hash: u64,
    window: [u8; WINDOW],
}

impl Cutter {
    /// Only the initial state or a real cut. A buffered EOF remainder
    /// cannot be used to establish this state for the next input.
    pub fn at_cut(&self) -> bool {
        self.len == 0
    }

    pub fn feed(&mut self, bytes: &[u8]) {
        let policy = self.policy;
        // FastCDC-style normalization: test one more high bit before the
        // target and one fewer from the target onward.
        let strict = u64::MAX / (2 * policy.target as u64);
        let loose = u64::MAX / (policy.target as u64 / 2);
        self.scan.bytes_scanned += bytes.len();
        for &byte in bytes {
            self.len += 1;
            let hit = match policy.algorithm {
                Algorithm::Fixed => self.len == policy.target,
                Algorithm::Gear => {
                    self.hash = (self.hash << 1).wrapping_add(GEAR[byte as usize]);
                    let threshold = if self.len < policy.target {
                        strict
                    } else {
                        loose
                    };
                    self.hash <= threshold
                }
                Algorithm::Rabin => {
                    let slot = (self.len - 1) % WINDOW;
                    self.hash = append(self.hash, byte) ^ OUT[self.window[slot] as usize];
                    self.window[slot] = byte;
                    self.hash & (policy.target as u64 - 1) == 0
                }
            };
            if self.len == policy.max || (self.len >= policy.min && hit) {
                self.scan.forced_cuts += usize::from(!hit);
                self.scan.lengths.push(self.len);
                self.len = 0;
                self.hash = 0;
                self.window = [0; WINDOW];
            }
        }
    }

    pub fn finish(mut self) -> Scan {
        if self.len != 0 {
            self.scan.lengths.push(self.len);
        }
        self.scan
    }
}

// First 256 SplitMix64 outputs, starting with state zero.
const GEAR: [u64; 256] = {
    let mut table = [0; 256];
    let mut state = 0_u64;
    let mut i = 0;
    while i < table.len() {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        table[i] = z ^ (z >> 31);
        i += 1;
    }
    table
};

// MSB-first polynomial remainder over GF(2). Appending a byte can overflow
// the degree-53 remainder by eight bits; precompute their cancellation.
const POLYNOMIAL: u64 = 0x003d_a335_8b4d_c173;
const WINDOW: usize = 64;
const REDUCE: [u64; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < table.len() {
        let high = (i as u64) << 53;
        let mut remainder = high;
        let mut shift = 8;
        while shift > 0 {
            shift -= 1;
            if remainder & (1 << (53 + shift)) != 0 {
                remainder ^= POLYNOMIAL << shift;
            }
        }
        table[i] = high ^ remainder;
        i += 1;
    }
    table
};

const fn append(hash: u64, byte: u8) -> u64 {
    ((hash << 8) | byte as u64) ^ REDUCE[(hash >> 45) as usize]
}

// Remove the outgoing byte's contribution *after* appending its successor.
const OUT: [u64; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < table.len() {
        let mut hash = i as u64;
        let mut n = 0;
        while n < WINDOW {
            hash = append(hash, 0);
            n += 1;
        }
        table[i] = hash;
        i += 1;
    }
    table
};
