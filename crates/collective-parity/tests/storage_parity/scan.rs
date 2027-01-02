//! Keyless, in-memory inspection. No SQLite queries, decrypted view, file
//! exclusions or durable copies of diagnostic captures.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use collective_object::ACCESS_ENVELOPE_V1;
use collective_storage_fs::parity_harness::{Effect, Event, Fingerprint, Point, observe};
use serde::Serialize;

use super::account::{Account, Image};
use super::trace::{AFTER, BEFORE, NOTE, NS, PATH, TEMP, Trace, UUID};
use super::{Failure, Result, require};

const ACCESS: &[u8] = b"\x0faccess-envelope\x01";
const OBJECT: &[u8] = b"\x01\x00\x01\x01\x00\x00";

#[derive(Default, Serialize)]
pub struct Scans {
    pub images: usize,
    pub bytes: usize,
    pub peak_named_bytes: u64,
    pub peak_with_reservation: u64,
    pub ciphertext_hashes: usize,
    pub wal: usize,
    pub switch: usize,
    pub replay_wal: usize,
    pub reserve: usize,
}

pub struct Scanner {
    filter: Vec<bool>,
    patterns: BTreeMap<u16, Vec<Fingerprint>>,
    pub counts: Scans,
}

impl Scanner {
    pub fn new(trace: &Trace) -> Result<Self> {
        let mut scanner = Self {
            filter: vec![false; 1 << 16],
            patterns: BTreeMap::new(),
            counts: Scans::default(),
        };
        for mark in [
            NS.as_str().as_bytes(),
            PATH,
            NOTE,
            TEMP,
            BEFORE,
            AFTER,
            &UUID,
            &ACCESS_ENVELOPE_V1.namespace_uuid,
            OBJECT,
            ACCESS,
            b"access-envelope",
            b"collective://",
            b"public-parity",
            b"synthetic public",
            b"synthetic disposable",
            b"synthetic retained",
            b"synthetic deleted",
            b"synthetic first",
            b"synthetic second",
            b"inventory-2",
            b"transaction-1",
        ] {
            scanner.add(Fingerprint::of(mark));
        }
        for (cid, raw) in &trace.raw {
            scanner.add(Fingerprint::of(cid.as_canonical_bytes()));
            scanner.add(Fingerprint::of(cid.to_text().as_bytes()));
            scanner.add_all(Fingerprint::forms(
                cid.digest()
                    .try_into()
                    .map_err(|_| Failure::Check("digest size"))?,
            )?);
            for part in raw.as_chunks::<32>().0 {
                scanner.add(Fingerprint::of(part));
            }
            scanner.add(Fingerprint::of(
                raw.last_chunk::<32>().expect("public fixture"),
            ));
        }
        let mut pins = [&trace.old, &trace.new];
        pins.sort();
        let list = pins.map(|cid| cid.as_canonical_bytes()).concat();
        scanner.add(Fingerprint::of(&list));
        scanner.add_all(Fingerprint::forms(&[0xab; 32])?);
        scanner.calibrate(trace, &list)?;
        Ok(scanner)
    }

    fn add(&mut self, mark: Fingerprint) {
        self.filter[usize::from(mark.bucket)] = true;
        self.patterns.entry(mark.bucket).or_default().push(mark);
    }

    pub fn add_all(&mut self, marks: impl IntoIterator<Item = Fingerprint>) {
        for mark in marks {
            self.add(mark);
        }
    }

    pub fn ciphertext(&mut self, hash: &[u8; 32]) -> Result {
        self.add_all(Fingerprint::forms(hash)?);
        require(self.found(hash), "ciphertext scanner calibration")?;
        self.counts.ciphertext_hashes += 1;
        Ok(())
    }

    fn found(&self, bytes: &[u8]) -> bool {
        bytes
            .array_windows::<6>()
            .enumerate()
            .any(|(offset, prefix)| {
                let bucket = Fingerprint::bucket(prefix);
                self.filter[usize::from(bucket)]
                    && self.patterns[&bucket]
                        .iter()
                        .any(|mark| mark.matches(&bytes[offset..]))
            })
    }

    fn matches(&self, name: &[u8], bytes: &[u8]) -> bool {
        self.found(name) || self.found(bytes)
    }

    fn calibrate(&self, trace: &Trace, pins: &[u8]) -> Result {
        for positive in [
            PATH,
            BEFORE,
            AFTER,
            NS.as_str().as_bytes(),
            trace.shared.as_canonical_bytes(),
            trace.new.to_text().as_bytes(),
            trace.old.digest(),
            &trace.raw[&trace.cache][1024..1056],
            OBJECT,
            ACCESS,
            pins,
            &[0xab; 32],
            &b"ab".repeat(32),
            &b"AB".repeat(32),
        ] {
            require(
                self.matches(positive, &[]) && self.matches(b"data", positive),
                "scanner calibration",
            )?;
        }
        require(
            !self.matches(b"data-wal", b"unrelated negative control"),
            "scanner false positive",
        )
    }

    pub fn diagnostic(&self, error: &collective_storage::LocalStoreError) -> Result {
        require(
            !self.found(format!("{error:?}\n{error}").as_bytes()),
            "diagnostic leak",
        )
    }

    pub fn scan(&mut self, image: &Image) -> Result {
        for (name, bytes) in &image.files {
            require(!self.matches(name.as_bytes(), bytes), "cold image leak")?;
            self.counts.bytes += bytes.len() + name.len();
            match name.as_str() {
                "store/data-wal" if !bytes.is_empty() => self.counts.wal += 1,
                "store/switch" if !bytes.is_empty() => self.counts.switch += 1,
                "store/replay-wal" if !bytes.is_empty() => self.counts.replay_wal += 1,
                "store/reserve" | "reserve" => self.counts.reserve += 1,
                _ => {}
            }
        }
        self.counts.peak_named_bytes = self.counts.peak_named_bytes.max(image.allocated);
        self.counts.images += 1;
        Ok(())
    }
}

pub struct Frame {
    pub point: Point,
    pub image: Rc<Image>,
}

#[derive(Default)]
struct Tape {
    frames: Vec<Frame>,
    hashes: Vec<[u8; 32]>,
    peak: u64,
    error: Option<Failure>,
}

/// Record *before* an injected failure returns to SQLite. Adjacent equal
/// images can share storage, but keep every barrier occurrence in the tape.
#[derive(Default)]
pub struct Recorder(Rc<RefCell<Tape>>);

impl Recorder {
    pub fn start(&self, account: &Account, inject: Option<(usize, Effect)>) -> impl Drop + use<> {
        let account = account.clone();
        let tape = self.0.clone();
        observe(move |event| {
            let mut tape = tape.borrow_mut();
            match event {
                Event::ObjectRead(_) | Event::SqlRead(_) | Event::Inventory { .. } => {}
                Event::CiphertextHash(hash) => tape.hashes.push(hash),
                Event::Reservation {
                    requested,
                    allocated,
                    limit,
                } => {
                    // The immediately preceding unlink removes the quota
                    // probe's name, not its allocation.
                    let peak = tape
                        .frames
                        .last()
                        .filter(|f| f.point == Point::AfterUnlink)
                        .and_then(|f| f.image.allocated.checked_add(allocated.max(requested)));
                    match peak {
                        Some(n) if n <= limit => tape.peak = tape.peak.max(n),
                        _ => tape.error = Some(Failure::Check("unaccounted reservation")),
                    }
                }
                Event::Barrier(point) => {
                    let index = tape.frames.len();
                    match account.capture() {
                        Ok(image) => {
                            let image = match tape.frames.last() {
                                Some(prev) if *prev.image == image => prev.image.clone(),
                                _ => Rc::new(image),
                            };
                            tape.frames.push(Frame { point, image });
                        }
                        Err(error) => tape.error = Some(error),
                    }
                    if let Some((target, effect)) = inject
                        && index == target
                    {
                        return Some(effect);
                    }
                }
            }
            None
        })
    }

    pub fn finish(self, scanner: &mut Scanner) -> Result<Vec<Frame>> {
        let tape = Rc::into_inner(self.0)
            .expect("observer still active")
            .into_inner();
        if let Some(error) = tape.error {
            return Err(error);
        }
        scanner.counts.peak_with_reservation = scanner.counts.peak_with_reservation.max(tape.peak);
        for hash in tape.hashes {
            scanner.ciphertext(&hash)?;
        }
        let mut previous = None;
        for frame in &tape.frames {
            if previous.is_none_or(|p| !Rc::ptr_eq(p, &frame.image)) {
                scanner.scan(&frame.image)?;
            }
            previous = Some(&frame.image);
        }
        Ok(tape.frames)
    }
}

#[test]
fn scanner_refuses_filename_and_cross_page_leaks_and_broken_controls() -> Result {
    let trace = Trace::new()?;
    let mut scanner = Scanner::new(&trace)?;
    let mut image = Image::default();
    image.files.insert(trace.new.to_text(), vec![]);
    require(scanner.scan(&image).is_err(), "missed CID filename")?;
    image.files.clear();
    let mut slack = vec![0; 8192];
    slack[4095..4095 + AFTER.len()].copy_from_slice(AFTER);
    image.files.insert("unrecognized-temp".into(), slack);
    require(scanner.scan(&image).is_err(), "missed bytes across pages")?;
    scanner.filter.fill(false);
    require(
        scanner.calibrate(&trace, AFTER).is_err(),
        "broken scanner accepted",
    )
}
