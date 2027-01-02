//! One foreground owner. Keep the lock for admission and final delivery,
//! never across a source wait or decoding. A handle never resolves a name.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use collective_fs::draft::directory::{EntryKind, MAX_NAME_BYTES, validate_name};
use collective_fs::draft::file::File;
use collective_fs::draft::reader::{Reader, Resolved};
use collective_fs::draft::{MAX_PATH_BYTES, MAX_PATH_COMPONENTS, path_components};
use collective_object::Cid;
use futures_lite::future::block_on;

use crate::benchmark::Trace;
use crate::source::{Attempt, Cache, Counters, Limits, Snapshot, Window};
use crate::{DRAFT, Error, MAX_READ, ROOT, Result};

pub(crate) const JOINS: usize = 8;
pub const HANDLES: usize = 64;
pub const NODES: usize = 4096;
pub const BOOKKEEPING: usize = 8 << 20;
// Reserve the raw-cache index, recent misses, bindings, top lists, handles
// and active table up front. Charge checked metadata per live inode.
pub(crate) const FIXED: usize = 2 << 20;
pub(crate) const MISS_TTL: Duration = Duration::from_millis(250);
pub const DEADLINE: Duration = Duration::from_secs(5);
const COOKIE_STRIDE: u64 = 512;

fn identity() -> Result<u64> {
    static NEXT: AtomicU64 = AtomicU64::new(ROOT + 1);
    NEXT.try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
        (n < i64::MAX as u64 / COOKIE_STRIDE).then_some(n + 1)
    })
    .map_err(|_| Error::Overflow)
}

pub(crate) fn alias(name: &str) -> Result<()> {
    if name.len() > 32 {
        return Err(Error::TooLong);
    }
    if !name
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_alphanumeric)
        || name.contains('.')
        || validate_name(name).is_err()
    {
        return Err(Error::Invalid);
    }
    Ok(())
}

fn child_path(parent: &str, name: &str) -> Result<String> {
    if name.len() > MAX_NAME_BYTES {
        return Err(Error::TooLong);
    }
    if name.contains('/') {
        return Err(Error::Invalid);
    }
    let path = if parent.is_empty() {
        name.to_owned()
    } else {
        format!("{parent}/{name}")
    };
    if path.len() > MAX_PATH_BYTES || path.split('/').count() > MAX_PATH_COMPONENTS {
        return Err(Error::TooLong);
    }
    let _ = path_components(&path).map_err(|_| Error::Invalid)?;
    Ok(path)
}

/// No operation accepts a source, a CID, or an OS path.
#[derive(Clone, Copy, Debug)]
pub enum Operation<'a> {
    Lookup {
        parent: u64,
        name: &'a [u8],
    },
    Attr {
        node: u64,
        handle: Option<u64>,
    },
    Open {
        node: u64,
        kind: EntryKind,
        writing: bool,
    },
    List {
        node: u64,
        handle: u64,
        position: u64,
    },
    Read {
        node: u64,
        handle: u64,
        offset: u64,
        count: u32,
    },
    Mutation,
    Unsupported,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Attributes {
    pub node: u64,
    pub kind: EntryKind,
    pub size: u64,
}

#[derive(Debug)]
pub enum Reply {
    Attributes(Attributes),
    Opened(u64),
    Directory(Listing),
    Bytes(Vec<u8>),
}

type Names = Arc<[(String, EntryKind)]>;

#[derive(Debug)]
pub struct Listing {
    names: Names,
    handle: u64,
    start: usize,
}

impl Listing {
    /// `add` returns true only if the complete entry fitted. Resume from
    /// the last accepted cookie, not the first rejected one.
    pub fn fill(&self, mut add: impl FnMut(&str, EntryKind, u64) -> bool) -> Result<()> {
        for (index, (name, kind)) in self.names.iter().enumerate().skip(self.start) {
            let next = self.handle * COOKIE_STRIDE + index as u64 + 1;
            if !add(name, *kind, next) {
                if index == self.start {
                    return Err(Error::Invalid);
                }
                break;
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct Binding {
    // One claim bit per fixed join. A root switch retains the join but
    // creates a distinct immutable source, even when switching back.
    pub(crate) slot: u8,
    pub(crate) source: Arc<Snapshot>,
}

enum Contents {
    File(Arc<File>),
    Directory(Names),
}

impl Contents {
    fn verified(resolved: Resolved, path: &str) -> Result<Self> {
        match resolved {
            Resolved::File(file) => Ok(Self::File(Arc::new(file))),
            Resolved::Directory(directory) => {
                let mut names = Vec::with_capacity(directory.entries().len());
                for entry in directory.entries() {
                    child_path(path, &entry.name)?;
                    names.push((entry.name.clone(), entry.kind));
                }
                Ok(Self::Directory(names.into()))
            }
        }
    }

    fn charge(&self) -> usize {
        match self {
            Self::Directory(names) => names.iter().map(|(name, _)| 64 + name.len()).sum(),
            Self::File(file) => file.inline_bytes().map_or_else(
                || {
                    file.parts()
                        .iter()
                        .map(|p| 128 + p.child.cid().as_canonical_bytes().len())
                        .sum()
                },
                <[u8]>::len,
            ),
        }
    }
}

pub(crate) struct Node {
    pub(crate) binding: Binding,
    pub(crate) parent: u64,
    pub(crate) path: String,
    contents: Contents,
    lookups: u64,
    charge: usize,
}

impl Node {
    fn attributes(&self, node: u64) -> Attributes {
        let (kind, size) = match &self.contents {
            Contents::Directory(_) => (EntryKind::Directory, 0),
            Contents::File(file) => (EntryKind::File, file.byte_len()),
        };
        Attributes { node, kind, size }
    }
}

pub(crate) struct Handle {
    pub(crate) node: u64,
    top: Option<(u64, Names)>,
    closing: bool,
}

pub(crate) struct Pending {
    pub(crate) slot: u8,
    pub(crate) handle: Option<u64>,
    pub(crate) error: Option<Error>,
    pub(crate) deadline: Instant,
    pub(crate) background: bool,
}

pub(crate) struct State {
    pub(crate) attached: bool,
    pub(crate) epoch: u64,
    pub(crate) joins: BTreeMap<String, Binding>,
    pub(crate) nodes: BTreeMap<u64, Node>,
    pub(crate) misses: VecDeque<(Instant, u64, String)>,
    pub(crate) handles: BTreeMap<u64, Handle>,
    pub(crate) active: BTreeMap<u64, Pending>,
    pub(crate) cache: Cache,
    pub(crate) window: Window,
    pub(crate) counters: Counters,
    pub(crate) trace: Option<Trace>,
    pub(crate) bookkeeping: usize,
    pub(crate) connected: bool,
    pub(crate) paused: bool,
    pub(crate) last_failure: Option<(String, Cid, Error)>,
}

pub struct View {
    pub(crate) uid: u32,
    pub(crate) limits: Limits,
    state: Mutex<State>,
    pub(crate) controls: Mutex<()>,
    pub(crate) wake: Condvar,
}

enum Work {
    Lookup {
        parent: u64,
        path: String,
    },
    Read {
        handle: u64,
        file: Arc<File>,
        range: std::ops::Range<u64>,
    },
}

enum Plan {
    Local(Reply),
    Verify(Binding, Work),
}

enum Verified {
    Node(Contents),
    Bytes(Vec<u8>),
}

impl Work {
    fn verify(
        &self,
        view: &View,
        request: u64,
        binding: &Binding,
        stage: &mut Attempt,
    ) -> Result<Verified> {
        let data = matches!(self, Self::Read { .. });
        let mut reader = Reader::new(binding.source.reference(), DRAFT, async |cid| {
            stage.fetch(view, request, binding, cid, data)
        })
        .map_err(|_| Error::Unsupported)?;
        match self {
            Self::Lookup { path, .. } => {
                let target = block_on(reader.resolve(path))?;
                Ok(Verified::Node(Contents::verified(target, path)?))
            }
            Self::Read { file, range, .. } => {
                let bytes = block_on(reader.read_file_root(file, Some(range.clone())))?;
                if bytes.len() as u64 != range.end - range.start {
                    return Err(Error::Malformed);
                }
                Ok(Verified::Bytes(bytes))
            }
        }
    }
}

impl View {
    pub fn new(uid: u32, joins: Vec<(&str, Snapshot)>, limits: Limits) -> Result<Self> {
        limits.validate()?;
        if joins.is_empty() || joins.len() > JOINS {
            return Err(Error::Invalid);
        }
        let mut active = BTreeMap::<String, Binding>::new();
        let mut cache = Cache::default();
        for (index, (name, source)) in joins.into_iter().enumerate() {
            alias(name)?;
            if active.iter().any(|(other, binding)| {
                other.eq_ignore_ascii_case(name) || binding.source.root == source.root
            }) {
                return Err(Error::Invalid);
            }
            let binding = Binding {
                slot: 1 << index,
                source: Arc::new(source),
            };
            if !limits.cold {
                cache.seed(&binding);
            }
            active.insert(name.to_owned(), binding);
        }
        Ok(Self {
            uid,
            limits,
            state: Mutex::new(State {
                attached: true,
                epoch: 0,
                joins: active,
                nodes: BTreeMap::new(),
                misses: VecDeque::new(),
                handles: BTreeMap::new(),
                active: BTreeMap::new(),
                window: Window::new(Instant::now()),
                counters: Counters {
                    peak_bookkeeping: FIXED,
                    peak_cache: cache.bytes,
                    ..Counters::default()
                },
                trace: None,
                cache,
                bookkeeping: FIXED,
                connected: true,
                paused: false,
                last_failure: None,
            }),
            controls: Mutex::default(),
            wake: Condvar::new(),
        })
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("view lock")
    }

    /// Reply exactly once, with authority held through delivery. The callback
    /// must not call back into the view. No unverified prefix can escape.
    pub fn dispatch<T>(
        &self,
        uid: u32,
        request: u64,
        op: Operation<'_>,
        deliver: impl FnOnce(Result<Reply>) -> T,
    ) -> T {
        self.dispatch_from(uid, request, false, op, deliver)
    }

    pub(crate) fn dispatch_from<T>(
        &self,
        uid: u32,
        request: u64,
        background: bool,
        op: Operation<'_>,
        deliver: impl FnOnce(Result<Reply>) -> T,
    ) -> T {
        let now = Instant::now();
        let mut state = self.lock();
        state.counters.background_requests += u64::from(background);
        let plan = state.prepare(self, uid, request, now, op);
        let (binding, work) = match plan {
            Ok(Plan::Local(reply)) => return deliver(Ok(reply)),
            Err(error) => {
                state.failure(error, None);
                return deliver(Err(error));
            }
            Ok(Plan::Verify(binding, work)) => (binding, work),
        };
        let handle = match &work {
            Work::Read { handle, .. } => Some(*handle),
            Work::Lookup { .. } => None,
        };
        state.active.insert(
            request,
            Pending {
                slot: binding.slot,
                handle,
                error: None,
                deadline: now + DEADLINE,
                background,
            },
        );
        state.counters.peak_active = state.counters.peak_active.max(state.active.len());
        drop(state);

        let mut stage = Attempt::default();
        let verified = work.verify(self, request, &binding, &mut stage);
        let mut state = self.lock();
        let result = state.check(request).and_then(|_| match (work, verified?) {
            (Work::Lookup { parent, path }, Verified::Node(contents)) => {
                state.publish(&binding, parent, path, contents)
            }
            (Work::Read { .. }, Verified::Bytes(bytes)) => Ok(Reply::Bytes(bytes)),
            _ => unreachable!(),
        });
        match &result {
            Ok(reply) => {
                state.admit(stage, binding.slot);
                if let Reply::Bytes(bytes) = reply {
                    state.counters.delivered_bytes += bytes.len() as u64;
                }
            }
            Err(error) => state.failure(*error, Some(&binding)),
        }
        let miss = matches!(result, Err(Error::Absent));
        let sent = deliver(result);
        if miss && let Operation::Lookup { parent, name } = op {
            // Keep invalidation keys for at most two admission windows plus
            // the two already active walks. Start the TTL after delivery.
            let now = Instant::now();
            while state
                .misses
                .front()
                .is_some_and(|(time, ..)| now.duration_since(*time) >= MISS_TTL)
            {
                state.misses.pop_front();
            }
            let name = str::from_utf8(name).expect("validated component");
            state.misses.push_back((now, parent, name.to_owned()));
        }
        state.active.remove(&request);
        self.wake.notify_all();
        sent
    }

    /// Release and cancellation are not behind the work or rate limit.
    pub fn release(&self, node: u64, handle: u64) -> Result<()> {
        let mut state = self.lock();
        state.handle(node, handle)?;
        state
            .handles
            .get_mut(&handle)
            .expect("checked handle")
            .closing = true;
        while state.active.values().any(|p| p.handle == Some(handle)) {
            state = self.wake.wait(state).expect("view lock");
        }
        state.handles.remove(&handle);
        state.reap(node);
        Ok(())
    }

    pub fn forget(&self, node: u64, count: u64) {
        let mut state = self.lock();
        if let Some(entry) = state.nodes.get_mut(&node) {
            entry.lookups = entry.lookups.saturating_sub(count);
            state.reap(node);
        }
    }

    /// False means the caller must retry (the interrupt may beat dispatch).
    pub fn interrupt(&self, request: u64) -> bool {
        let mut state = self.lock();
        let Some(pending) = state.active.get_mut(&request) else {
            return false;
        };
        pending.error.get_or_insert(Error::Interrupted);
        state.counters.interrupts += 1;
        self.wake.notify_all();
        true
    }
}

impl State {
    pub(crate) fn check(&self, request: u64) -> Result<Duration> {
        let pending = self.active.get(&request).ok_or(Error::Stale)?;
        if let Some(error) = pending.error {
            return Err(error);
        }
        pending
            .deadline
            .checked_duration_since(Instant::now())
            .ok_or(Error::TimedOut)
    }

    pub(crate) fn admit(&mut self, stage: Attempt, slot: u8) {
        self.counters.evictions += stage.commit(slot, &mut self.cache);
        self.counters.peak_cache = self.counters.peak_cache.max(self.cache.bytes);
    }

    pub(crate) fn failure(&mut self, error: Error, binding: Option<&Binding>) {
        self.counters.failures += 1;
        self.counters.busy += u64::from(error == Error::Busy);
        if let Some(binding) = binding
            && let Some((name, _)) = self.joins.iter().find(|(_, b)| b.slot == binding.slot)
        {
            self.last_failure = Some((name.clone(), binding.source.root.clone(), error));
        }
    }

    fn handle(&self, node: u64, handle: u64) -> Result<&Handle> {
        self.handles
            .get(&handle)
            .filter(|h| h.node == node && !h.closing)
            .ok_or(Error::Stale)
    }

    fn current(&self, node: u64) -> Result<&Node> {
        self.nodes
            .get(&node)
            .filter(|n| {
                self.joins
                    .values()
                    .any(|b| Arc::ptr_eq(&b.source, &n.binding.source))
            })
            .ok_or(Error::Stale)
    }

    fn attributes(&self, node: u64, handle: Option<u64>) -> Result<Attributes> {
        if let Some(handle) = handle {
            self.handle(node, handle)?;
        }
        if node == ROOT {
            return Ok(Attributes {
                node,
                kind: EntryKind::Directory,
                size: 0,
            });
        }
        let entry = if handle.is_some() {
            self.nodes.get(&node).ok_or(Error::Stale)?
        } else {
            self.current(node)?
        };
        Ok(entry.attributes(node))
    }

    fn prepare(
        &mut self,
        view: &View,
        uid: u32,
        request: u64,
        now: Instant,
        op: Operation<'_>,
    ) -> Result<Plan> {
        let rate = self.charge_request(now, view.limits);
        if uid != view.uid {
            return Err(Error::Denied);
        }
        if !self.attached {
            return Err(Error::Stale);
        }
        if matches!(
            op,
            Operation::Mutation | Operation::Open { writing: true, .. }
        ) {
            self.counters.mutations += 1;
            return Err(Error::ReadOnly);
        }
        rate?;
        if self.active.len() >= view.limits.concurrency || self.active.contains_key(&request) {
            return Err(Error::Busy);
        }
        if now.elapsed() >= DEADLINE {
            return Err(Error::TimedOut);
        }
        match op {
            Operation::Lookup { parent, name } => {
                self.counters.lookups += 1;
                let name = str::from_utf8(name).map_err(|_| Error::Invalid)?;
                let (binding, path) = if parent == ROOT {
                    alias(name)?;
                    (
                        self.joins.get(name).ok_or(Error::NotJoined)?.clone(),
                        String::new(),
                    )
                } else {
                    let entry = self.current(parent)?;
                    if !matches!(entry.contents, Contents::Directory(_)) {
                        return Err(Error::NotDirectory);
                    }
                    (entry.binding.clone(), child_path(&entry.path, name)?)
                };
                if let Some(reply) = self.resident(&binding, parent, &path)? {
                    return Ok(Plan::Local(reply));
                }
                if self.nodes.len() + 1 >= NODES {
                    return Err(Error::Busy);
                }
                Ok(Plan::Verify(binding, Work::Lookup { parent, path }))
            }
            Operation::Attr { node, handle } => {
                self.counters.attributes += 1;
                Ok(Plan::Local(Reply::Attributes(
                    self.attributes(node, handle)?,
                )))
            }
            Operation::Open { node, kind, .. } => {
                self.counters.opens += 1;
                if self.attributes(node, None)?.kind != kind {
                    return Err(match kind {
                        EntryKind::File => Error::IsDirectory,
                        EntryKind::Directory => Error::NotDirectory,
                    });
                }
                if self.handles.len() == HANDLES {
                    return Err(Error::Busy);
                }
                let top = (node == ROOT).then(|| {
                    let names = self
                        .joins
                        .keys()
                        .map(|name| (name.clone(), EntryKind::Directory))
                        .collect();
                    (self.epoch, names)
                });
                let handle = identity()?;
                self.handles.insert(
                    handle,
                    Handle {
                        node,
                        top,
                        closing: false,
                    },
                );
                Ok(Plan::Local(Reply::Opened(handle)))
            }
            Operation::List {
                node,
                handle,
                position,
            } => {
                self.counters.listings += 1;
                let opened = self.handle(node, handle)?;
                let names = if let Some((epoch, names)) = &opened.top {
                    if *epoch != self.epoch {
                        return Err(Error::Stale);
                    }
                    names
                } else {
                    let entry = self.nodes.get(&node).ok_or(Error::Stale)?;
                    let Contents::Directory(names) = &entry.contents else {
                        return Err(Error::NotDirectory);
                    };
                    names
                };
                let start = (position % COOKIE_STRIDE) as usize;
                if position != 0
                    && (position / COOKIE_STRIDE != handle || start == 0 || start > names.len())
                {
                    return Err(Error::Invalid);
                }
                Ok(Plan::Local(Reply::Directory(Listing {
                    names: names.clone(),
                    handle,
                    start,
                })))
            }
            Operation::Read {
                node,
                handle,
                offset,
                count,
            } => {
                self.counters.reads += 1;
                self.handle(node, handle)?;
                let entry = self.nodes.get(&node).ok_or(Error::Stale)?;
                let Contents::File(file) = &entry.contents else {
                    return Err(Error::IsDirectory);
                };
                if count > MAX_READ || offset > i64::MAX as u64 {
                    return Err(Error::Invalid);
                }
                let end = (offset as i64)
                    .checked_add(count as i64)
                    .ok_or(Error::Overflow)? as u64;
                if count == 0 || offset >= file.byte_len() {
                    return Ok(Plan::Local(Reply::Bytes(Vec::new())));
                }
                Ok(Plan::Verify(
                    entry.binding.clone(),
                    Work::Read {
                        handle,
                        file: file.clone(),
                        range: offset..end.min(file.byte_len()),
                    },
                ))
            }
            Operation::Mutation => Err(Error::ReadOnly),
            Operation::Unsupported => Err(Error::Unsupported),
        }
    }

    fn resident(&mut self, binding: &Binding, parent: u64, path: &str) -> Result<Option<Reply>> {
        for (&id, entry) in &mut self.nodes {
            if entry.parent == parent
                && Arc::ptr_eq(&entry.binding.source, &binding.source)
                && entry.path == path
            {
                entry.lookups = entry.lookups.checked_add(1).ok_or(Error::Overflow)?;
                return Ok(Some(Reply::Attributes(entry.attributes(id))));
            }
        }
        Ok(None)
    }

    fn publish(
        &mut self,
        binding: &Binding,
        parent: u64,
        path: String,
        contents: Contents,
    ) -> Result<Reply> {
        if let Some(reply) = self.resident(binding, parent, &path)? {
            return Ok(reply);
        }
        let charge = 512 + path.capacity() + contents.charge();
        if self.nodes.len() + 1 >= NODES || charge > BOOKKEEPING - self.bookkeeping {
            return Err(Error::Busy);
        }
        let node = identity()?;
        let entry = Node {
            binding: binding.clone(),
            parent,
            path,
            contents,
            lookups: 1,
            charge,
        };
        let attr = entry.attributes(node);
        self.bookkeeping += charge;
        self.counters.peak_bookkeeping = self.counters.peak_bookkeeping.max(self.bookkeeping);
        self.nodes.insert(node, entry);
        Ok(Reply::Attributes(attr))
    }

    pub(crate) fn remove_node(&mut self, node: u64) {
        if let Some(entry) = self.nodes.remove(&node) {
            self.bookkeeping -= entry.charge;
            self.misses.retain(|(_, parent, _)| *parent != node);
        }
    }

    fn reap(&mut self, node: u64) {
        if self.nodes.get(&node).is_some_and(|n| n.lookups == 0)
            && !self.handles.values().any(|h| h.node == node)
        {
            self.remove_node(node);
        }
    }
}
