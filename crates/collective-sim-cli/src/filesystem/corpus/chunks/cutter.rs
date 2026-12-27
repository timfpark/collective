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
    pub(super) algorithm: Algorithm,
    pub(super) min: usize,
    pub(super) target: usize,
    pub(super) max: usize,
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
        let mut lengths = Vec::new();
        let mut bytes_scanned = 0;
        let mut forced_cuts = 0;
        let mut len = 0;
        let mut hash = 0_u64;
        let mut window = [0_u8; WINDOW];
        // FastCDC-style normalization: test one more high bit before the
        // target and one fewer from the target onward.
        let strict = u64::MAX / (2 * self.target as u64);
        let loose = u64::MAX / (self.target as u64 / 2);
        for buffer in buffers {
            let bytes = buffer.as_ref();
            bytes_scanned += bytes.len();
            for &byte in bytes {
                len += 1;
                let hit = match self.algorithm {
                    Algorithm::Fixed => len == self.target,
                    Algorithm::Gear => {
                        hash = (hash << 1).wrapping_add(GEAR[byte as usize]);
                        hash <= if len < self.target { strict } else { loose }
                    }
                    Algorithm::Rabin => {
                        let slot = (len - 1) % WINDOW;
                        hash = append(hash, byte) ^ OUT[window[slot] as usize];
                        window[slot] = byte;
                        hash & (self.target as u64 - 1) == 0
                    }
                };
                if len == self.max || (len >= self.min && hit) {
                    forced_cuts += usize::from(!hit);
                    lengths.push(len);
                    len = 0;
                    hash = 0;
                    window = [0; WINDOW];
                }
            }
        }
        if len != 0 {
            lengths.push(len);
        }
        Scan {
            lengths,
            bytes_scanned,
            forced_cuts,
        }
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
