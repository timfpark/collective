//! Gear operates on the byte stream; anchors operate on the resulting
//! ordered occurrences, including repetitions, at each manifest level.

use collective_object::{Cid, ObjectRef};

use super::build::Writer;
use super::{
    Child, DATA_BYTES, Entity, Error, FILE_BYTES, FILE_HEIGHT, FILE_PARTS, FILE_WIDTH, FLAT_BYTES,
    FLAT_PARTS, INLINE_BYTES, MIN_PART, Manifest, add, malformed,
};

const TABLE: [u64; 256] = {
    let mut table = [0; 256];
    let mut state = 0u64;
    let mut i = 0;
    while i < table.len() {
        state = state.wrapping_add(0x9e3779b97f4a7c15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        table[i] = z ^ (z >> 31);
        i += 1;
    }
    table
};

#[derive(Default)]
pub(super) struct Gear {
    hash: u64,
    size: u64,
}

impl Gear {
    /// Number of bytes consumed from this buffer up to and including
    /// the first cut. On `None` retain state for the next input buffer.
    pub(super) fn scan(&mut self, bytes: &[u8]) -> Option<usize> {
        for (i, &byte) in bytes.iter().enumerate() {
            self.hash = (self.hash << 1).wrapping_add(TABLE[byte as usize]);
            self.size += 1;
            let bits = if self.size < 262_144 { 19 } else { 17 };
            if self.size == DATA_BYTES.max
                || (self.size >= MIN_PART && self.hash >> (64 - bits) == 0)
            {
                *self = Self::default();
                return Some(i + 1);
            }
        }
        None
    }
}

fn cut(position: usize, part: &Child) -> bool {
    position == FILE_WIDTH.max as usize || (position >= 8 && part.child.cid().digest()[0] & 3 == 0)
}

impl Child {
    /// The locally last item may be a tail. Recheck that item when its
    /// parent turns out not to be on the global right edge.
    pub(super) fn check_extent(&self, parent: u64, right: bool) -> Result<(), Error> {
        if parent <= 1 {
            DATA_BYTES.check(self.length)?;
            if self.width != 0 || self.parts != 1 {
                return Err(malformed("data occurrence has index fields"));
            }
        } else {
            FILE_BYTES.check(self.length)?;
            FILE_WIDTH.check(self.width)?;
            FILE_PARTS.check(self.parts)?;
            if self.width == 0 || (!right && self.width < 8) {
                return Err(malformed("short interior file group"));
            }
            // parent <= 4 and width <= 16, so these products fit in u64.
            let levels = (parent - 2) as u32;
            let tail = u64::from(right);
            let min = (self.width - tail) * 8u64.pow(levels) + tail;
            let max = self.width * FILE_WIDTH.max.pow(levels);
            if !(min..=max).contains(&self.parts) {
                return Err(malformed("impossible subtree occurrence count"));
            }
        }
        let tail = u64::from(right);
        let min = (self.parts - tail) * MIN_PART + tail;
        if !(min..=self.parts * DATA_BYTES.max).contains(&self.length) {
            return Err(malformed("impossible subtree length"));
        }
        Ok(())
    }
}

impl Manifest {
    fn parts(&self) -> u64 {
        // Object-local checks have already bounded this sum.
        self.children.iter().map(|part| part.parts).sum()
    }

    pub(super) fn check_root(&self) -> Result<(), Error> {
        if self.height > 0
            && ((self.total <= FLAT_BYTES.max && self.parts() <= FLAT_PARTS.max)
                || self.children.len() < 2
                || self.children.iter().map(|p| p.width).sum::<u64>() <= FILE_WIDTH.max)
        {
            return Err(malformed("redundant file index"));
        }
        Ok(())
    }

    pub(super) fn check_group(
        &self,
        height: u64,
        expected: &Child,
        right: bool,
    ) -> Result<(), Error> {
        if self.height != height
            || self.total != expected.length
            || self.children.len() as u64 != expected.width
            || self.parts() != expected.parts
        {
            return Err(malformed("file index contradicts parent"));
        }
        for (i, part) in self.children.iter().enumerate() {
            let last = i + 1 == self.children.len();
            if last && !right {
                part.check_extent(height, false)?;
            }
            if !(last && right) && cut(i + 1, part) != last {
                return Err(malformed("noncanonical file index cut"));
            }
        }
        Ok(())
    }
}

pub(super) struct FileBuilder<'a> {
    writer: &'a mut Writer,
    gear: Gear,
    total: u64,
    tail: Vec<u8>,
    parts: Vec<Child>,
    last_cut: Vec<u8>,
}

impl<'a> FileBuilder<'a> {
    pub(super) fn new(writer: &'a mut Writer) -> Self {
        Self {
            writer,
            gear: Gear::default(),
            total: 0,
            tail: Vec::new(),
            parts: Vec::new(),
            last_cut: Vec::new(),
        }
    }

    pub(super) fn push(&mut self, mut bytes: &[u8]) -> Result<(), Error> {
        self.total = FILE_BYTES.check(add(self.total, bytes.len() as u64)?)?;
        while !bytes.is_empty() {
            // Only an exact repeat between two proven Gear resets can
            // reuse a cut. In particular an EOF tail never enters this cache.
            if self.tail.is_empty() && bytes == self.last_cut {
                FILE_PARTS.check(self.parts.len() as u64 + 1)?;
                self.parts
                    .push(self.parts.last().expect("previous cut").clone());
                break;
            }
            let Some(n) = self.gear.scan(bytes) else {
                self.tail.extend_from_slice(bytes);
                break;
            };
            self.tail.extend_from_slice(&bytes[..n]);
            self.emit()?;
            bytes = &bytes[n..];
        }
        Ok(())
    }

    fn emit(&mut self) -> Result<(), Error> {
        FILE_PARTS.check(self.parts.len() as u64 + 1)?;
        let data = Entity::Data(std::mem::take(&mut self.tail));
        let cid = self.writer.store(&data)?;
        let Entity::Data(bytes) = data else {
            unreachable!()
        };
        self.parts.push(Child {
            child: ObjectRef::public(cid),
            length: bytes.len() as u64,
            width: 0,
            parts: 1,
        });
        self.last_cut = bytes;
        Ok(())
    }

    pub(super) fn finish(mut self) -> Result<Cid, Error> {
        if self.total <= INLINE_BYTES.max {
            return self.writer.store(&Entity::Inline(self.tail));
        }
        if !self.tail.is_empty() {
            self.emit()?;
        }
        if self.parts.len() as u64 <= FLAT_PARTS.max && self.total <= FLAT_BYTES.max {
            return self.writer.store(&Entity::Manifest(Manifest {
                height: 0,
                total: self.total,
                children: self.parts,
            }));
        }
        let mut level = self.parts;
        let mut height = 1;
        loop {
            FILE_HEIGHT.check(height)?;
            if level.len() <= FILE_WIDTH.max as usize {
                return self.writer.store(&Entity::Manifest(Manifest {
                    height,
                    total: self.total,
                    children: level,
                }));
            }
            let mut next = Vec::new();
            let mut remaining = level.into_iter();
            while remaining.len() != 0 {
                let n = remaining
                    .as_slice()
                    .iter()
                    .enumerate()
                    .position(|(i, part)| cut(i + 1, part))
                    .map_or(remaining.len(), |i| i + 1);
                let children: Vec<_> = remaining.by_ref().take(n).collect();
                let length = children.iter().try_fold(0, |sum, p| add(sum, p.length))?;
                let parts = children.iter().try_fold(0, |sum, p| add(sum, p.parts))?;
                let cid = self.writer.store(&Entity::Manifest(Manifest {
                    height,
                    total: length,
                    children,
                }))?;
                next.push(Child {
                    child: ObjectRef::public(cid),
                    length,
                    width: n as u64,
                    parts,
                });
            }
            level = next;
            height += 1;
        }
    }
}
