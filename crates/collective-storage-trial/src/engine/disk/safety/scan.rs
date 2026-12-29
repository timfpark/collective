//! Keyless search over captured bytes, including filenames and unused pages.
//! Keep only fingerprints of secret canaries, never the key or a decryptor.

use std::collections::{BTreeMap, BTreeSet};

use zeroize::Zeroizing;

use super::Image;
use crate::telemetry::{Failure, Result};
use crate::workload::{Key, Workload, digest};

const OBJECT: &[u8] = b"\x81\x00\x81\x82\x00\x00";
const ENVELOPE: &[u8] = b"\x0faccess-envelope\x01";
const KEY_CONTROL: &[u8; 32] = b"positive control for key scanner";

fn hex(bytes: &[u8]) -> Zeroizing<Vec<u8>> {
    const DIGITS: &[u8] = b"0123456789abcdef";
    let mut text = Zeroizing::new(Vec::with_capacity(2 * bytes.len()));
    for &b in bytes {
        text.push(DIGITS[usize::from(b >> 4)]);
        text.push(DIGITS[usize::from(b & 15)]);
    }
    text
}

// Reject most offsets cheaply. A filter hit alone is never evidence.
fn bucket(bytes: &[u8; 6]) -> usize {
    let [a, b, c, d, e, f] = *bytes;
    let tag = usize::from(u16::from_le_bytes([
        a ^ c.rotate_left(1) ^ e.rotate_left(2),
        b ^ d.rotate_left(1) ^ f.rotate_left(2),
    ]));
    // A random canary must not make every sparse byte a hash candidate.
    if tag == 0 && *bytes != [0; 6] { 1 } else { tag }
}

#[derive(Eq, Ord, PartialEq, PartialOrd)]
pub(super) struct Fingerprint {
    bucket: usize,
    length: usize,
    hash: Key,
}

impl Fingerprint {
    fn of(bytes: &[u8]) -> Self {
        Self {
            bucket: bucket(bytes.first_chunk().unwrap()),
            length: bytes.len(),
            hash: digest(bytes),
        }
    }

    pub fn binary_and_text(bytes: &Key) -> [Self; 3] {
        let mut text = hex(bytes);
        let lower = Self::of(&text);
        text.make_ascii_uppercase();
        [Self::of(bytes), lower, Self::of(&text)]
    }
}

pub(super) struct Scanner {
    filter: Vec<bool>,
    patterns: BTreeMap<usize, BTreeSet<Fingerprint>>,
    controls: Vec<Vec<u8>>,
}

impl Scanner {
    pub fn new(input: &Workload, key_marks: [Fingerprint; 3]) -> Self {
        let mut scanner = Self {
            filter: vec![false; 1 << 16],
            patterns: BTreeMap::new(),
            controls: Vec::new(),
        };
        for mark in key_marks {
            scanner.insert(mark);
        }
        scanner.hash(KEY_CONTROL);
        for pattern in [
            b"trial.buffers".as_slice(),
            b"collection.local_commits",
            b"catalog",
            b"\0\0\0\x05index",
            b"trial-folder/post.txt",
            b"trial correction note",
            b"collective://",
            b"access-envelope",
            ENVELOPE,
            OBJECT,
            b"\x81\x00\x81\x81\x00\x00",
            b"\x81\x81\x00\x00\x81\x81",
            b"\xf3\x00\xf4\xf5\x00\x00",
            b"\xd7\x67\xac\xf7\xbf\x5c\x45\xe5\x88\x5c\x6d\xc4\xfd\x70\xe5\xd7",
        ] {
            scanner.insert(Fingerprint::of(pattern));
        }
        for (key, node) in &input.nodes {
            // The digest is also a suffix of both binary and base16 CIDs.
            scanner.hash(key);
            for chunk in node.bytes.as_chunks::<32>().0 {
                scanner.insert(Fingerprint::of(chunk));
            }
        }
        for save in &input.saves {
            scanner.insert(Fingerprint::of(&save.entry));
            scanner.insert(Fingerprint::of(&save.entry[36..]));
        }
        let raw = &input.nodes[&input.leaf(1, 0)].bytes;
        let cid = [b"\x81\x81\x20".as_slice(), &digest(raw)].concat();
        let ciphertext = digest(b"scanner control: opaque encrypted object");
        scanner.hash(&ciphertext);
        scanner.controls = vec![
            raw[..32].to_vec(),
            b"trial correction note".to_vec(),
            cid.clone(),
            hex(&cid).to_vec(),
            digest(raw).to_vec(),
            ciphertext.to_vec(),
            input.save(1).commit.to_vec(),
            OBJECT.to_vec(),
            ENVELOPE.to_vec(),
            KEY_CONTROL.to_vec(),
            hex(KEY_CONTROL).to_vec(),
        ];
        scanner
    }

    fn insert(&mut self, pattern: Fingerprint) {
        self.filter[pattern.bucket] = true;
        self.patterns
            .entry(pattern.bucket)
            .or_default()
            .insert(pattern);
    }

    pub fn hash(&mut self, hash: &Key) {
        for pattern in Fingerprint::binary_and_text(hash) {
            self.insert(pattern);
        }
    }

    pub fn usage(&mut self, objects: u64, metadata: u64) {
        let counts = [objects.to_be_bytes(), metadata.to_be_bytes()].concat();
        // The bounded trace has small counts. Avoid a six-zero prefix.
        self.insert(Fingerprint::of(&counts[6..]));
    }

    fn found(&self, data: &[u8]) -> bool {
        // Most of a small redb image is unallocated, zero-filled space.
        // Skip only starts whose entire filter prefix is known to miss.
        const BLOCK: usize = 4096;
        for base in (0..data.len()).step_by(BLOCK) {
            let tail = &data[base..];
            let skip = if !self.filter[0] && tail.starts_with(&[0; BLOCK]) {
                BLOCK - 5
            } else {
                0
            };
            if self.find_starts(&tail[skip..], BLOCK - skip) {
                return true;
            }
        }
        false
    }

    fn find_starts(&self, data: &[u8], count: usize) -> bool {
        for (offset, head) in data.array_windows::<6>().take(count).enumerate() {
            let i = bucket(head);
            if self.filter[i]
                && self.patterns[&i].iter().any(|p| {
                    data[offset..]
                        .get(..p.length)
                        .is_some_and(|bytes| digest(bytes) == p.hash)
                })
            {
                return true;
            }
        }
        false
    }

    fn matches(&self, name: &[u8], bytes: &[u8]) -> bool {
        self.found(name) || self.found(bytes)
    }

    pub fn scan(&self, image: &Image) -> Result<()> {
        if self
            .controls
            .iter()
            .any(|c| !self.matches(b"data", c) || !self.matches(c, &[]))
            || self.matches(b"data-wal", b"negative scanner control")
        {
            return Err(Failure::ScannerCalibration);
        }
        for (name, bytes) in &image.0 {
            if self.matches(name.as_bytes(), bytes) {
                return Err(Failure::ColdImageLeak);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_known_bytes_in_names_and_slack_and_rejects_a_broken_scanner() {
        let input = Workload::recovery();
        let key = digest(b"disposable scanner test");
        let mut scanner = Scanner::new(&input, Fingerprint::binary_and_text(&key));
        let sealed_hash = digest(b"known sealed row");
        scanner.hash(&sealed_hash);
        scanner.usage(13312, 360);
        let counts = [13312_u64.to_be_bytes(), 360_u64.to_be_bytes()].concat();
        let mut image = Image(BTreeMap::from([("data-wal".into(), vec![0; 8192])]));
        assert_eq!(scanner.scan(&image), Ok(()));
        for needle in [
            key.as_slice(),
            &sealed_hash,
            &counts,
            &input.save(2).entry,
            &input.leaf(3, 0),
            ENVELOPE,
            OBJECT,
            &input.nodes[&input.leaf(2, 0)].bytes[256..320],
        ] {
            let data = image.0.get_mut("data-wal").unwrap();
            data.fill(0);
            data[4095..4095 + needle.len()].copy_from_slice(needle);
            assert_eq!(scanner.scan(&image), Err(Failure::ColdImageLeak));
        }
        let name = String::from_utf8(hex(&input.save(3).commit).to_vec()).unwrap();
        let named = Image(BTreeMap::from([(name, vec![])]));
        assert_eq!(scanner.scan(&named), Err(Failure::ColdImageLeak));
        scanner.filter.fill(false);
        assert_eq!(scanner.scan(&named), Err(Failure::ScannerCalibration));
    }
}
