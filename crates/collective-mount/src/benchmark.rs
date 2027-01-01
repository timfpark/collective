//! Matched control for ADR 0042. Bypass the kernel, nodes and handles, not
//! the draft reader, verification, source ledger or transactional LRU.

use std::ops::Range;
use std::time::Instant;

use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::file::MAX_DATA_BYTES;
use collective_fs::draft::reader::{Reader, Resolved};
use collective_object::Cid;
use futures_lite::future::block_on;

use crate::source::{Attempt, Cache};
use crate::view::{Binding, Pending};
use crate::{Change, DRAFT, Error, Limits, Result, Snapshot, Status, View};

pub use crate::source::TEMPORARY_BYTES;
pub use crate::view::{BOOKKEEPING, DEADLINE, HANDLES, NODES};

#[derive(Clone)]
pub enum Fault {
    Missing(Cid),
    Corrupt(Cid),
    DropOnce(Cid),
}

pub(crate) struct Trace {
    pub fault: Option<Fault>,
    pub requested: Option<Vec<Cid>>,
    pub negotiated_read_ahead: Option<u32>,
}

impl View {
    pub(crate) fn trial(
        uid: u32,
        joins: Vec<(&str, Snapshot)>,
        limits: Limits,
        fault: Option<Fault>,
        trace_requests: bool,
    ) -> Result<Self> {
        let mut view = Self::new(
            uid,
            joins,
            Limits {
                cold: false,
                ..limits
            },
        )?;
        view.limits = limits;
        let mut state = view.lock();
        if limits.cold {
            state.counters.evictions = state.cache.resident().len() as u64;
            state.cache = Cache::default();
        }
        state.trace = Some(Trace {
            fault,
            requested: trace_requests.then(Vec::new),
            negotiated_read_ahead: None,
        });
        drop(state);
        Ok(view)
    }
}

pub enum Query {
    List(Option<usize>),
    Lookup,
    Read,
    Playback,
    Range(Range<u64>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Answer {
    Listing(Vec<(String, EntryKind)>),
    File(u64),
    Directory,
    Bytes(Vec<u8>),
}

/// An independent single-caller session. No public arbitrary-CID lookup
/// and no mount or live source, even on Linux.
pub struct MatchedReader {
    view: View,
    binding: Binding,
}

impl MatchedReader {
    pub fn new(snapshot: Snapshot, limits: Limits, fault: Option<Fault>) -> Result<Self> {
        let view = View::trial(0, vec![("web", snapshot)], limits, fault, true)?;
        let binding = view.lock().joins["web"].clone();
        Ok(Self { view, binding })
    }

    pub fn status(&self) -> Status {
        self.view.status()
    }

    pub fn close(self) -> Result<Status> {
        self.view.change(Change::Stop, |_| Ok(()))?;
        Ok(self.view.status())
    }

    pub fn query(
        &mut self,
        path: &str,
        query: Query,
        first_window: impl FnOnce(),
    ) -> Result<Answer> {
        let now = Instant::now();
        let mut state = self.view.lock();
        state.charge_request(now, self.view.limits)?;
        state.counters.peak_active = 1;
        state.active.insert(
            1,
            Pending {
                slot: self.binding.slot,
                handle: None,
                error: None,
                deadline: now + DEADLINE,
                background: false,
            },
        );
        drop(state);

        let mut stage = Attempt::default();
        let answer = self.verify(path, query, first_window, &mut stage);
        let mut state = self.view.lock();
        let answer = state.check(1).and(answer);
        state.active.remove(&1);
        match &answer {
            Ok(value) => {
                state.admit(stage, self.binding.slot);
                if let Answer::Bytes(bytes) = value {
                    state.counters.delivered_bytes += bytes.len() as u64;
                }
            }
            Err(error) => state.failure(*error, Some(&self.binding)),
        }
        answer
    }

    fn verify(
        &self,
        path: &str,
        query: Query,
        first_window: impl FnOnce(),
        stage: &mut Attempt,
    ) -> Result<Answer> {
        let binding = &self.binding;
        let mut reader = Reader::new(binding.source.reference(), DRAFT, async |cid| {
            stage.fetch(&self.view, 1, binding, cid, false)
        })
        .map_err(|_| Error::Unsupported)?;
        Ok(match query {
            Query::List(limit) => {
                let directory = block_on(reader.list(path))?;
                Answer::Listing(
                    directory
                        .entries()
                        .iter()
                        .take(limit.unwrap_or(usize::MAX))
                        .map(|e| (e.name.clone(), e.kind))
                        .collect(),
                )
            }
            Query::Lookup => match block_on(reader.resolve(path))? {
                Resolved::File(file) => Answer::File(file.byte_len()),
                Resolved::Directory(_) => Answer::Directory,
            },
            Query::Read => Answer::Bytes(block_on(reader.read_file(path))?),
            Query::Range(range) => Answer::Bytes(block_on(reader.read_range(path, range))?),
            Query::Playback => {
                let Resolved::File(file) = block_on(reader.resolve(path))? else {
                    return Err(Error::IsDirectory);
                };
                // Each returned window is a complete verified read. Never
                // stage the entire track against a single request budget.
                let mut first = Some(first_window);
                let mut bytes = Vec::new();
                for start in (0..file.byte_len()).step_by(MAX_DATA_BYTES) {
                    let end = (start + MAX_DATA_BYTES as u64).min(file.byte_len());
                    let mut window = Reader::new(binding.source.reference(), DRAFT, async |cid| {
                        stage.fetch(&self.view, 1, binding, cid, false)
                    })
                    .map_err(|_| Error::Unsupported)?;
                    let verified = block_on(window.read_file_root(&file, Some(start..end)))?;
                    let mut state = self.view.lock();
                    state.check(1)?;
                    state.admit(std::mem::take(stage), binding.slot);
                    drop(state);
                    bytes.extend(verified);
                    if let Some(mark) = first.take() {
                        mark();
                    }
                }
                Answer::Bytes(bytes)
            }
        })
    }
}
