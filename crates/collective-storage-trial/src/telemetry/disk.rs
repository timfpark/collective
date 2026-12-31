//! Per-worker deltas. Charge the full configured page cache even if it never
//! fills. SQLite exposes barriers, not the individual syncs inside its VFS.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::{AuxiliaryBytes, DiskBlocks, EngineCounters, Failure, LIMITS, Result};

pub const CACHE_BYTES: usize = 32 << 20;

#[derive(Debug, Default)]
struct Barriers {
    count: u64,
    time: Duration,
    failed: bool,
    redb_blocks: u64,
}

#[derive(Clone, Debug, Default)]
pub struct Syncs(Arc<Mutex<Barriers>>);

impl Syncs {
    pub fn time<T, E>(
        &self,
        operation: impl FnOnce() -> std::result::Result<T, E>,
    ) -> std::result::Result<T, E> {
        let start = Instant::now();
        let result = operation();
        let elapsed = start.elapsed();
        let mut totals = self.0.lock().unwrap();
        totals.time += elapsed;
        totals.count += 1;
        totals.failed |= result.is_err();
        result
    }

    pub fn checked_count(&self) -> Result<u64> {
        let totals = self.0.lock().unwrap();
        if totals.failed {
            return Err(Failure::Durability);
        }
        Ok(totals.count)
    }

    pub fn redb_allocation(&self, blocks: u64) {
        let mut totals = self.0.lock().unwrap();
        totals.redb_blocks = totals.redb_blocks.max(blocks);
    }
}

#[cfg(target_os = "linux")]
fn io_counter() -> Option<&'static Mutex<std::fs::File>> {
    static COUNTER: std::sync::OnceLock<Option<Mutex<std::fs::File>>> = std::sync::OnceLock::new();
    COUNTER
        .get_or_init(|| std::fs::File::open("/proc/self/io").ok().map(Mutex::new))
        .as_ref()
}

/// Retain `/proc/self/io` before `SodiumProtection` sets `PR_SET_DUMPABLE = 0`
/// on Linux, after which non-root processes cannot open it again.
pub fn prime_device_counters() {
    #[cfg(target_os = "linux")]
    let _ = io_counter();
}

#[cfg(target_os = "linux")]
fn device_bytes() -> Result<Option<(u64, u64)>> {
    use std::io::{Read, Seek};

    let mut file = io_counter()
        .ok_or(Failure::CountersUnavailable)?
        .lock()
        .map_err(|_| Failure::CountersUnavailable)?;
    file.rewind().map_err(|_| Failure::CountersUnavailable)?;
    let mut io = String::new();
    file.read_to_string(&mut io)
        .map_err(|_| Failure::CountersUnavailable)?;
    let counter = |prefix| {
        io.lines()
            .find_map(|line| line.strip_prefix(prefix))
            .and_then(|s| s.trim().parse().ok())
            .ok_or(Failure::CountersUnavailable)
    };
    Ok(Some((counter("read_bytes:")?, counter("write_bytes:")?)))
}

#[cfg(target_os = "macos")]
pub(crate) fn device_bytes() -> Result<Option<(u64, u64)>> {
    super::macos_io::disk_io_bytes().map(Some)
}

#[derive(Default)]
pub struct Meter {
    pub syncs: Syncs,
    pub logical: u64,
    before: Option<(u64, u64)>,
    initial: Option<u64>,
    current: u64,
    peak: DiskBlocks,
    auxiliary: AuxiliaryBytes,
}

impl Meter {
    pub fn begin(&mut self) -> Result<()> {
        self.syncs.checked_count()?;
        *self.syncs.0.lock().unwrap() = Barriers::default();
        self.logical = 0;
        self.peak = DiskBlocks::default();
        self.auxiliary = AuxiliaryBytes::default();
        self.initial = None;
        self.before = device_bytes()?;
        Ok(())
    }

    pub fn sample(&mut self, blocks: DiskBlocks) -> Result<()> {
        let bytes = blocks.allocated_bytes()?;
        self.initial.get_or_insert(bytes);
        self.current = bytes;
        if bytes > self.peak.allocated_bytes()? {
            self.peak = blocks;
        }
        let redb_blocks = self.syncs.0.lock().unwrap().redb_blocks;
        if redb_blocks > self.peak.data {
            self.peak.data = redb_blocks;
        }
        self.auxiliary.temporary = self.auxiliary.temporary.max(blocks.temporary * 512);
        self.auxiliary.wal = self.auxiliary.wal.max(blocks.wal * 512);
        self.auxiliary.staging = self.auxiliary.staging.max(blocks.staging * 512);
        if self.peak.allocated_bytes()? > LIMITS.disk_bytes {
            return Err(Failure::DiskLimit);
        }
        Ok(())
    }

    pub fn counters(&self) -> Result<EngineCounters> {
        let device = match (self.before, device_bytes()?) {
            (Some((r, w)), Some((read, written))) => Some((
                read.checked_sub(r).ok_or(Failure::CountersUnavailable)?,
                written.checked_sub(w).ok_or(Failure::CountersUnavailable)?,
            )),
            (None, None) => None,
            _ => return Err(Failure::CountersUnavailable),
        };
        let syncs = self.syncs.0.lock().unwrap();
        Ok(EngineCounters {
            peak_logical_bytes: self.logical,
            peak_cache_bytes: CACHE_BYTES as u64,
            peak_disk_blocks: self.peak,
            peak_auxiliary_bytes: Some(self.auxiliary),
            device_read_bytes: device.map(|(r, _)| r),
            device_write_bytes: device.map(|(_, w)| w),
            sync_count: syncs.count,
            sync_ns: syncs
                .time
                .as_nanos()
                .try_into()
                .map_err(|_| Failure::AccountingOverflow)?,
            reclaimed_bytes: self
                .initial
                .ok_or(Failure::CountersUnavailable)?
                .saturating_sub(self.current),
        })
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use std::io::Write;

    use collective_storage_fs::SodiumProtection;

    use super::{device_bytes, prime_device_counters};

    #[test]
    fn device_counters_remain_readable_after_disabling_dumps() {
        prime_device_counters();
        let protection = SodiumProtection::provision(None, |_, _| Ok(()), || Ok(())).unwrap();
        let first = device_bytes().unwrap().unwrap();
        let mut file = tempfile::tempfile().unwrap();
        file.write_all(&vec![0x5a; 256 * 1024]).unwrap();
        file.sync_all().unwrap();
        let second = device_bytes().unwrap().unwrap();
        assert!(second.0 >= first.0 && second.1 >= first.1);
        #[cfg(target_os = "macos")]
        assert!(second.1 > first.1);
        drop(protection);
    }
}
