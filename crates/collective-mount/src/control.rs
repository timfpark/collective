//! Local trial control. Serialize name reuse through drain and notification.
//! Never wait for the kernel while holding a callback's delivery lock.

use std::sync::Arc;

use collective_object::Cid;

use crate::source::Cache;
use crate::view::{FIXED, State, alias};
use crate::{Counters, Error, ROOT, Result, Snapshot, View};

pub enum Change<'a> {
    Rename(&'a str, &'a str),
    Switch(&'a str, Snapshot),
    Leave(&'a str),
    Unmount,
    Stop,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Invalidation {
    Entry(u64, String),
    Inode(u64),
}

#[derive(Debug)]
pub struct Status {
    pub attached: bool,
    pub joins: Vec<(String, Cid)>,
    pub nodes: usize,
    pub handles: usize,
    pub active: usize,
    pub connected: bool,
    pub paused: bool,
    pub cache_bytes: usize,
    pub bookkeeping: usize,
    pub counters: Counters,
    /// Paired trial only. Capture the source and cache traces under the
    /// same lock as the counters, preserving retry order.
    pub requested: Vec<Cid>,
    pub resident: Vec<Cid>,
    pub negotiated_read_ahead: Option<u32>,
    pub last_failure: Option<(String, Cid, Error)>,
}

impl View {
    pub fn status(&self) -> Status {
        let state = self.lock();
        Status {
            attached: state.attached,
            joins: state
                .joins
                .iter()
                .map(|(n, b)| (n.clone(), b.source.root.clone()))
                .collect(),
            nodes: state.nodes.len() + usize::from(state.attached),
            handles: state.handles.len(),
            active: state.active.len(),
            connected: state.connected,
            paused: state.paused,
            cache_bytes: state.cache.bytes,
            bookkeeping: state.bookkeeping,
            counters: state.counters,
            requested: state
                .trace
                .as_ref()
                .and_then(|t| t.requested.clone())
                .unwrap_or_default(),
            resident: state
                .trace
                .as_ref()
                .map(|_| state.cache.resident())
                .unwrap_or_default(),
            negotiated_read_ahead: state.trace.as_ref().and_then(|t| t.negotiated_read_ahead),
            last_failure: state.last_failure.clone(),
        }
    }

    /// Controlled source fault, not a network switch. Hits remain local.
    pub fn source(&self, connected: bool, paused: bool) {
        let mut state = self.lock();
        state.connected = connected;
        state.paused = paused && connected;
        self.wake.notify_all();
    }

    /// A failed notification is not a successful withdrawal. Close access
    /// to the entire view and require teardown instead of continuing stale.
    pub fn change(
        &self,
        change: Change<'_>,
        mut notify: impl FnMut(Invalidation) -> std::io::Result<()>,
    ) -> Result<()> {
        let _control = self.controls.lock().expect("control lock");
        let mut state = self.lock();
        if !state.attached {
            if matches!(change, Change::Stop) {
                state.joins.clear();
                state.cache = Cache::default();
                return Ok(());
            }
            return Err(Error::Stale);
        }
        let slot = match &change {
            Change::Rename(name, _) | Change::Switch(name, _) | Change::Leave(name) => {
                state.joins.get(*name).ok_or(Error::NotJoined)?.slot
            }
            Change::Unmount | Change::Stop => u8::MAX,
        };
        let mut events = state.invalidations(slot);
        let revoke = matches!(change, Change::Leave(_) | Change::Unmount | Change::Stop);
        match change {
            Change::Rename(old, new) => {
                alias(new)?;
                if state
                    .joins
                    .keys()
                    .any(|n| n != old && n.eq_ignore_ascii_case(new))
                {
                    return Err(Error::Invalid);
                }
                let binding = state.joins.remove(old).expect("selected join");
                state.joins.insert(new.to_owned(), binding);
                events.push(Invalidation::Entry(ROOT, new.to_owned()));
            }
            Change::Switch(name, replacement) => {
                if state
                    .joins
                    .values()
                    .any(|b| b.source.root == replacement.root)
                {
                    return Err(Error::Invalid);
                }
                let binding = state.joins.get_mut(name).expect("selected join");
                binding.source = Arc::new(replacement);
                let binding = binding.clone();
                if !self.limits.cold {
                    state.counters.evictions += state.cache.seed(&binding);
                    state.counters.peak_cache = state.counters.peak_cache.max(state.cache.bytes);
                }
            }
            Change::Leave(name) => {
                state.joins.remove(name);
                state.cache.release(slot);
                state.attached = !state.joins.is_empty();
            }
            Change::Unmount => state.attached = false,
            Change::Stop => {
                state.attached = false;
                state.joins.clear();
                state.cache = Cache::default();
            }
        }
        state.epoch += 1;
        // A pending lookup cannot create a new node in the old generation.
        // Already open reads survive a switch or rename, but not a leave.
        for pending in state.active.values_mut() {
            if pending.slot & slot != 0 && (revoke || pending.handle.is_none()) {
                pending.error = Some(Error::Stale);
            }
        }
        self.wake.notify_all();
        if revoke {
            for event in &events {
                if let Invalidation::Inode(node) = event {
                    state.remove_node(*node);
                }
            }
            while state.active.values().any(|p| p.slot & slot != 0) {
                state = self.wake.wait(state).expect("view lock");
            }
            if !state.attached {
                state.handles.clear();
            }
        }
        drop(state);
        let mut notify_all = |events: Vec<Invalidation>| {
            let mut result = Ok(());
            for event in events {
                if notify(event).is_err() {
                    result = Err(Error::Invalidation);
                }
            }
            result
        };
        let Err(failure) = notify_all(events) else {
            return Ok(());
        };

        // Closing the whole view also requires invalidating survivors.
        let mut state = self.lock();
        state.attached = false;
        for pending in state.active.values_mut() {
            pending.error = Some(Error::Stale);
        }
        self.wake.notify_all();
        while !state.active.is_empty() {
            state = self.wake.wait(state).expect("view lock");
        }
        let remaining = state.invalidations(u8::MAX);
        state.handles.clear();
        state.nodes.clear();
        state.misses.clear();
        state.bookkeeping = FIXED;
        drop(state);
        notify_all(remaining)?;
        Err(failure)
    }
}

impl State {
    fn invalidations(&self, slot: u8) -> Vec<Invalidation> {
        let mut events = vec![Invalidation::Inode(ROOT)];
        for (name, binding) in &self.joins {
            if binding.slot & slot != 0 {
                events.push(Invalidation::Entry(ROOT, name.clone()));
            }
        }
        for (_, parent, name) in &self.misses {
            if self
                .nodes
                .get(parent)
                .is_some_and(|n| n.binding.slot & slot != 0)
            {
                events.push(Invalidation::Entry(*parent, name.clone()));
            }
        }
        for (&id, node) in &self.nodes {
            if node.binding.slot & slot != 0 {
                if node.parent != ROOT {
                    let name = node.path.rsplit('/').next().expect("relative path");
                    events.push(Invalidation::Entry(node.parent, name.to_owned()));
                }
                events.push(Invalidation::Inode(id));
            }
        }
        events
    }
}
