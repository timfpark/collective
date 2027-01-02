//! Optional, synchronous observation below the disk adapters. Timed runs
//! have no recorder, image reads, forced spills or injected I/O.

use std::fmt;
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use rustix::process::{Resource, Rlimit, setrlimit};

use super::image::Image;
use crate::report::safety::{Event, Point};
use crate::workload::{Key, digest};

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Fault {
    Short,
    Torn,
    Lost,
    Reorder,
    Full,
    Sync(u8),
    DirectorySync,
    SqliteSync { after: bool },
    FileLimit,
    Rollback,
}

#[derive(Clone, Copy, Default, Eq, PartialEq)]
pub(super) enum Plan {
    #[default]
    Idle,
    Record,
    Inject(Fault),
    Stop(Point),
}

#[derive(Default)]
pub(super) struct Journal {
    pub cuts: Vec<(Point, Arc<Image>)>,
    pub ciphertext_hashes: Vec<Key>,
    pub fired: bool,
    pub interruption: Option<Arc<Image>>,
}

#[derive(Default)]
struct State {
    path: PathBuf,
    plan: Plan,
    log: Journal,
    pending: Vec<(u64, Vec<u8>)>,
    syncs: u8,
}

#[derive(Clone, Default)]
pub(super) struct Probe(Option<Arc<Mutex<State>>>);

impl fmt::Debug for Probe {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Probe")
    }
}

impl Probe {
    pub fn new(path: &Path) -> Self {
        Self(Some(Arc::new(Mutex::new(State {
            path: path.into(),
            ..State::default()
        }))))
    }

    pub fn start(&self, plan: Plan) {
        let mut state = self.0.as_ref().unwrap().lock().unwrap();
        state.plan = plan;
        state.syncs = 0;
    }

    pub fn finish(&self) -> Journal {
        let mut state = self.0.as_ref().unwrap().lock().unwrap();
        state.plan = Plan::Idle;
        state.pending.clear();
        std::mem::take(&mut state.log)
    }

    fn plan(&self) -> Plan {
        self.0
            .as_ref()
            .map_or(Plan::Idle, |s| s.lock().unwrap().plan)
    }

    pub fn active(&self) -> bool {
        self.plan() != Plan::Idle
    }

    pub fn ciphertext(&self, bytes: &[u8]) {
        if self.active() {
            let mut state = self.0.as_ref().unwrap().lock().unwrap();
            state.log.ciphertext_hashes.push(digest(bytes));
        }
    }

    pub fn inject(&self, fault: Fault) -> bool {
        let Some(state) = &self.0 else { return false };
        let mut state = state.lock().unwrap();
        if state.plan == Plan::Inject(fault) && !state.log.fired {
            state.log.fired = true;
            true
        } else {
            false
        }
    }

    fn point(&self, event: Event, after: bool) -> io::Result<()> {
        let Some(state) = &self.0 else { return Ok(()) };
        let point = Point { event, after };
        let sync_error =
            (event == Event::DirectorySync && !after && self.inject(Fault::DirectorySync))
                || (event == Event::SqliteSyncProxy && self.inject(Fault::SqliteSync { after }));
        let mut s = state.lock().unwrap();
        match s.plan {
            Plan::Idle => return Ok(()),
            Plan::Stop(target) => {
                if point == target {
                    // The supervisor checks this marker, kills and reaps the
                    // blocked owner. Never unwind through engine destructors.
                    io::stdout().write_all(b"!")?;
                    io::stdout().flush()?;
                    io::stdin().read_exact(&mut [0])?;
                    return Err(io::ErrorKind::Interrupted.into());
                }
                return Ok(());
            }
            Plan::Record | Plan::Inject(_) => {}
        }
        let image = Image::capture(&s.path)?;
        let image = match s.log.cuts.last() {
            Some((_, prev)) if **prev == image => prev.clone(),
            _ => Arc::new(image),
        };
        if s.log.fired && s.log.interruption.is_none() {
            s.log.interruption = Some(image.clone());
        }
        s.log.cuts.push((point, image));
        drop(s);
        if sync_error {
            return Err(io::Error::from_raw_os_error(nix::libc::EIO));
        }
        if event == Event::SqliteWrite && !after && self.inject(Fault::FileLimit) {
            // Only in the isolated limit worker, after any split-file staging.
            setrlimit(
                Resource::Fsize,
                Rlimit {
                    current: Some(0),
                    maximum: Some(0),
                },
            )?;
        }
        Ok(())
    }

    pub fn around<T, E: From<io::Error>>(
        &self,
        event: Event,
        operation: impl FnOnce() -> Result<T, E>,
    ) -> Result<T, E> {
        self.point(event, false)?;
        let result = operation();
        self.point(event, true)?;
        result
    }

    pub fn write_all(
        &self,
        event: Event,
        offset: u64,
        bytes: &[u8],
        write: impl FnMut(u64, &[u8]) -> io::Result<()>,
    ) -> io::Result<()> {
        Writer {
            probe: self,
            event,
            offset,
            write,
        }
        .write_all(bytes)
    }

    /// Only the current unsynced batch may be lost or reordered. Withhold
    /// the barrier in both cases: acknowledged data is never rolled back.
    pub fn sync(
        &self,
        event: Event,
        mut write: impl FnMut(u64, &[u8]) -> io::Result<()>,
        sync: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        self.around(event, || {
            if let Plan::Inject(fault) = self.plan() {
                let mut state = self.0.as_ref().unwrap().lock().unwrap();
                state.syncs += 1;
                if fault == Fault::Sync(state.syncs) {
                    state.log.fired = true;
                    return Err(io::Error::from_raw_os_error(nix::libc::EIO));
                }
                if !state.pending.is_empty() {
                    let mut pending = std::mem::take(&mut state.pending);
                    if fault == Fault::Reorder {
                        pending.reverse();
                        // Later sectors reached disk before the first one.
                        pending.pop();
                        for (offset, data) in pending {
                            write(offset, &data)?;
                        }
                    }
                    state.log.fired = true;
                    return Err(io::Error::from_raw_os_error(nix::libc::EIO));
                }
            }
            sync()
        })
    }
}

struct Writer<'a, W> {
    probe: &'a Probe,
    event: Event,
    offset: u64,
    write: W,
}

impl<W: FnMut(u64, &[u8]) -> io::Result<()>> Write for Writer<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.probe.around(self.event, || {
            if self.probe.inject(Fault::Full) {
                return Err(io::Error::from_raw_os_error(nix::libc::ENOSPC));
            }
            let part = bytes.len().div_ceil(2);
            if self.probe.inject(Fault::Torn) {
                (self.write)(self.offset, &bytes[..part])?;
                return Err(io::Error::from_raw_os_error(nix::libc::EIO));
            }
            if matches!(
                self.probe.plan(),
                Plan::Inject(Fault::Lost | Fault::Reorder)
            ) {
                let mut state = self.probe.0.as_ref().unwrap().lock().unwrap();
                for chunk in bytes.chunks(part) {
                    state.pending.push((self.offset, chunk.to_vec()));
                    self.offset += chunk.len() as u64;
                }
                return Ok(bytes.len());
            }
            let len = if self.probe.inject(Fault::Short) {
                part
            } else {
                bytes.len()
            };
            (self.write)(self.offset, &bytes[..len])?;
            self.offset += len as u64;
            Ok(len)
        })
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
