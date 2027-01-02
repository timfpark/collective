//! In-memory GetObject double. Source memory isn't reader cache space.
//! Stage claims, recency and new bytes until the whole operation verifies.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use collective_fs::draft::directory::Directory;
use collective_fs::draft::snapshot;
use collective_object::{Cid, ObjectRef};

use crate::benchmark::Fault;
use crate::view::{Binding, State, View};
use crate::{DRAFT, Error, MAX_READAHEAD, Result};

pub const CACHE_BYTES: usize = 16 << 20;
const CACHE_ENTRIES: usize = 4096;
// Two workers, each with 8 MiB staged and 8 MiB for decoding and the reply.
// The fixture writer emits uncompressed metadata and at most 1 MiB per part.
pub const TEMPORARY_BYTES: usize = 32 << 20;
const STAGING_BYTES: usize = TEMPORARY_BYTES / 4;

/// Construct only from a public in-memory draft. The root is checked at
/// join; no file, child directory or data part is opened here.
pub struct Snapshot {
    pub(crate) root: Cid,
    pub(crate) objects: BTreeMap<Cid, Box<[u8]>>,
}

impl Snapshot {
    pub fn verify(snapshot: snapshot::Snapshot) -> Result<Self> {
        let (root, objects) = snapshot.into_parts();
        let objects: BTreeMap<_, _> = objects
            .into_iter()
            .map(|object| {
                let (cid, bytes) = object.into_parts();
                (cid, bytes.into_boxed_slice())
            })
            .collect();
        let bytes = objects.get(root.cid()).ok_or(Error::Unavailable)?;
        Directory::decode(&root, bytes, DRAFT)?;
        Ok(Self {
            root: root.cid().clone(),
            objects,
        })
    }

    pub fn root(&self) -> &Cid {
        &self.root
    }

    pub fn encoded_bytes(&self) -> usize {
        self.objects.values().map(|bytes| bytes.len()).sum()
    }

    pub(crate) fn reference(&self) -> ObjectRef {
        ObjectRef::public(self.root.clone())
    }
}

/// Per-view budgets, including failed requests. Linux FUSE doesn't identify
/// speculative reads; charge *every* read miss to the prefetch budget when
/// read-ahead is on. Never exempt a presumed foreground application.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub offline: bool,
    pub cold: bool,
    pub read_ahead: bool,
    pub concurrency: usize,
    pub requests_per_second: u32,
    pub source_requests_per_second: u32,
    pub wire_bytes_per_second: usize,
    pub prefetch_bytes_per_second: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            offline: false,
            cold: false,
            read_ahead: true,
            concurrency: 2,
            requests_per_second: 8192,
            source_requests_per_second: 1024,
            wire_bytes_per_second: 16 << 20,
            prefetch_bytes_per_second: 12 << 20,
        }
    }
}

impl Limits {
    pub(crate) fn validate(self) -> Result<()> {
        let max = Self::default();
        if !(1..=max.concurrency).contains(&self.concurrency)
            || !(1..=max.requests_per_second).contains(&self.requests_per_second)
            || !(1..=max.source_requests_per_second).contains(&self.source_requests_per_second)
            || !(1..=max.wire_bytes_per_second).contains(&self.wire_bytes_per_second)
            || !(1..=max.prefetch_bytes_per_second).contains(&self.prefetch_bytes_per_second)
        {
            return Err(Error::Invalid);
        }
        Ok(())
    }

    /// Largest whole subdivision of the fixture part allowed by the kernel.
    pub fn max_readahead(&self, ceiling: u32) -> u32 {
        if !self.read_ahead {
            return 0;
        }
        let mut bytes = MAX_READAHEAD;
        while bytes > ceiling {
            bytes /= 2;
        }
        bytes
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Counters {
    pub requests: u64,
    pub lookups: u64,
    pub attributes: u64,
    pub listings: u64,
    pub opens: u64,
    pub reads: u64,
    pub mutations: u64,
    pub failures: u64,
    pub busy: u64,
    pub interrupts: u64,
    pub source_requests: u64,
    pub source_failures: u64,
    pub retries: u64,
    pub request_bytes: u64,
    pub reply_bytes: u64,
    pub prefetch_requests_charged: u64,
    pub prefetch_charged: u64,
    pub cache_hits: u64,
    pub evictions: u64,
    pub delivered_bytes: u64,
    pub background_requests: u64,
    pub background_source_requests: u64,
    pub background_wire_bytes: u64,
    pub peak_window_wire: usize,
    pub peak_window_prefetch: usize,
    pub peak_window_requests: u32,
    pub peak_window_attempts: u32,
    pub peak_active: usize,
    pub peak_cache: usize,
    pub peak_bookkeeping: usize,
}

pub(crate) struct Window {
    start: Instant,
    requests: u32,
    attempts: u32,
    wire: usize,
    prefetch: usize,
}

impl Window {
    pub(crate) fn new(start: Instant) -> Self {
        Self {
            start,
            requests: 0,
            attempts: 0,
            wire: 0,
            prefetch: 0,
        }
    }

    fn refresh(&mut self, now: Instant) {
        if now.duration_since(self.start) >= Duration::from_secs(1) {
            *self = Self::new(now);
        }
    }

    fn request(&mut self, now: Instant, limits: Limits) -> Result<()> {
        self.refresh(now);
        if self.requests >= limits.requests_per_second {
            return Err(Error::Busy);
        }
        self.requests += 1;
        Ok(())
    }

    fn charge(&mut self, limits: Limits, wire: usize, prefetch: usize) -> Result<()> {
        self.refresh(Instant::now());
        if self.attempts >= limits.source_requests_per_second
            || wire > limits.wire_bytes_per_second - self.wire
            || prefetch > limits.prefetch_bytes_per_second - self.prefetch
        {
            return Err(Error::Busy);
        }
        self.wire += wire;
        self.prefetch += prefetch;
        self.attempts += 1;
        Ok(())
    }
}

struct Entry {
    cid: Cid,
    raw: Arc<[u8]>,
    claims: u8,
}

#[derive(Default)]
pub(crate) struct Cache {
    lru: VecDeque<Entry>,
    pub(crate) bytes: usize,
}

impl Cache {
    pub(crate) fn resident(&self) -> Vec<Cid> {
        self.lru.iter().map(|entry| entry.cid.clone()).collect()
    }

    pub(crate) fn seed(&mut self, binding: &Binding) -> u64 {
        let source = &binding.source;
        let raw = Arc::from(source.objects[&source.root].as_ref());
        self.admit(binding.slot, source.root.clone(), raw) as u64
    }

    pub(crate) fn release(&mut self, slot: u8) {
        self.lru.retain_mut(|entry| {
            entry.claims &= !slot;
            if entry.claims == 0 {
                self.bytes -= entry.raw.len();
                return false;
            }
            true
        });
    }

    fn admit(&mut self, slot: u8, cid: Cid, raw: Arc<[u8]>) -> usize {
        if let Some(index) = self.lru.iter().position(|e| e.cid == cid) {
            let mut entry = self.lru.remove(index).expect("resident object");
            entry.claims |= slot;
            self.lru.push_back(entry);
            return 0;
        }
        let mut evictions = 0;
        while self.bytes + raw.len() > CACHE_BYTES || self.lru.len() == CACHE_ENTRIES {
            let Some(index) = self.lru.iter().position(|e| Arc::strong_count(&e.raw) == 1) else {
                return evictions;
            };
            self.bytes -= self.lru.remove(index).expect("resident victim").raw.len();
            evictions += 1;
        }
        self.bytes += raw.len();
        self.lru.push_back(Entry {
            cid,
            raw,
            claims: slot,
        });
        evictions
    }
}

impl State {
    pub(crate) fn charge_request(&mut self, now: Instant, limits: Limits) -> Result<()> {
        self.counters.requests += 1;
        self.window.request(now, limits)?;
        self.counters.peak_window_requests =
            self.counters.peak_window_requests.max(self.window.requests);
        Ok(())
    }

    fn charge_attempt(
        &mut self,
        limits: Limits,
        cid: &Cid,
        received: usize,
        data: bool,
        background: bool,
    ) -> Result<()> {
        // Draft GetObject: version byte + canonical CID, unframed raw reply.
        let sent = 1 + cid.as_canonical_bytes().len();
        let prefetch = if data && limits.read_ahead {
            sent + received
        } else {
            0
        };
        if self
            .trace
            .as_ref()
            .and_then(|t| t.requested.as_ref())
            .is_some_and(|r| r.len() == 512)
        {
            return Err(Error::Busy);
        }
        self.window.charge(limits, sent + received, prefetch)?;
        if let Some(requested) = self.trace.as_mut().and_then(|t| t.requested.as_mut()) {
            requested.push(cid.clone());
        }
        let c = &mut self.counters;
        c.peak_window_attempts = c.peak_window_attempts.max(self.window.attempts);
        c.peak_window_wire = c.peak_window_wire.max(self.window.wire);
        c.peak_window_prefetch = c.peak_window_prefetch.max(self.window.prefetch);
        c.source_requests += 1;
        c.request_bytes += sent as u64;
        c.prefetch_requests_charged += u64::from(prefetch != 0);
        c.prefetch_charged += prefetch as u64;
        if background {
            c.background_source_requests += 1;
            c.background_wire_bytes += sent as u64;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Attempt {
    staged: Vec<(Cid, Arc<[u8]>)>,
    bytes: usize,
}

impl Attempt {
    pub(crate) fn fetch(
        &mut self,
        view: &View,
        request: u64,
        binding: &Binding,
        cid: &Cid,
        data: bool,
    ) -> Result<Arc<[u8]>> {
        let mut state = view.lock();
        state.check(request)?;
        let raw = if let Some(entry) = state.cache.lru.iter().find(|e| e.cid == *cid) {
            let raw = entry.raw.clone();
            state.counters.cache_hits += 1;
            raw
        } else {
            if view.limits.offline {
                return Err(Error::Unavailable);
            }
            let background = state.active[&request].background;
            let fault = state.trace.as_ref().and_then(|t| t.fault.as_ref());
            let dropped = matches!(fault, Some(Fault::DropOnce(c)) if c == cid);
            let missing = matches!(fault, Some(Fault::Missing(c)) if c == cid);
            let corrupt = matches!(fault, Some(Fault::Corrupt(c)) if c == cid);
            if dropped {
                state.charge_attempt(view.limits, cid, 0, data, background)?;
                state.trace.as_mut().expect("injected drop").fault = None;
                state.counters.source_failures += 1;
                state.check(request)?;
            }
            let reply = binding
                .source
                .objects
                .get(cid)
                .filter(|_| state.connected && !missing);
            let received = reply.map_or(0, |bytes| bytes.len());
            if received > STAGING_BYTES - self.bytes {
                return Err(Error::Busy);
            }
            state.charge_attempt(view.limits, cid, received, data, background)?;
            state.counters.retries += u64::from(dropped);
            #[cfg(test)]
            view.wake.notify_all();
            while state.paused {
                let remaining = state.check(request)?;
                state = view
                    .wake
                    .wait_timeout(state, remaining)
                    .expect("view lock")
                    .0;
            }
            state.check(request)?;
            let Some(bytes) = reply.filter(|_| state.connected) else {
                state.counters.source_failures += 1;
                return Err(Error::Unavailable);
            };
            state.counters.reply_bytes += bytes.len() as u64;
            state.counters.source_failures += u64::from(corrupt);
            if background {
                state.counters.background_wire_bytes += bytes.len() as u64;
            }
            drop(state);
            let mut raw = Arc::<[u8]>::from(bytes.as_ref());
            if corrupt {
                Arc::make_mut(&mut raw)[0] ^= 1;
            }
            raw
        };
        if raw.len() > STAGING_BYTES - self.bytes {
            return Err(Error::Busy);
        }
        self.bytes += raw.len();
        self.staged.push((cid.clone(), raw.clone()));
        Ok(raw)
    }

    pub(crate) fn commit(self, slot: u8, cache: &mut Cache) -> u64 {
        self.staged
            .into_iter()
            .map(|(cid, raw)| cache.admit(slot, cid, raw) as u64)
            .sum()
    }
}
