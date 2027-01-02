//! Opt-in temporary snapshot membership trial (ADR 0045). One foreground
//! owner, no persistence, serving, polling or per-binding reader. Drivers
//! supply a clock and a single-source byte lookup only for active work.
//!
//! [`Catalog::prepare`] stages a verified directory. Check the proposal at
//! the caller before [`Proposal::commit`]. [`Catalog::select`] fixes the
//! identity and path synchronously; dispatch that selection, never its name.
//! Drop unfinished futures to cancel. Drop all work before dropping the owner.

mod cache;
mod index;
mod work;

use std::net::SocketAddr;
use std::sync::{Arc, Mutex, MutexGuard};

use collective_object::{Cid, FormatPolicy, ObjectRef};
use collective_runtime::CancellationToken;

use super::MAX_PATH_BYTES;
use super::directory::{Directory, EntryKind};
use super::file::MAX_FILE_BYTES;
use super::link::{MAX_ALIAS_BYTES, PublicLink, alias_prefix, safe_alias};
use crate::EntityError;
use cache::Cache;
use index::Members;

pub use cache::CacheUsage;
pub use work::{Output, PeerError, Policy, Request, Selection, Source, Verified};

const READS: usize = 2;
const VERIFY_BYTES: usize = 32 << 20;
const READ_BYTES: usize = 2 * MAX_FILE_BYTES as usize + (64 << 20);
const CATALOG_BASE: usize =
    size_of::<Catalog>() - size_of::<Cache>() + size_of::<(Id, String)>() + MAX_PATH_BYTES;

/// Smaller budgets allow pressure tests. Only the catalog ceiling can grow
/// beyond the matched run, up to 1 GiB for explicitly separate stress probes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    pub catalog_bytes: usize,
    pub bookkeeping_bytes: usize,
    pub cache_bytes: usize,
    pub work_bytes: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            catalog_bytes: 16 << 20,
            bookkeeping_bytes: 16 << 20,
            cache_bytes: 16 << 20,
            work_bytes: VERIFY_BYTES + READS * READ_BYTES,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    InvalidLimits,
    CatalogFull,
    Busy,
    Cancelled,
    Changed,
    Policy,
    InvalidAlias,
    AliasTaken,
    NotJoined,
    InvalidPath,
    TimedOut,
    Peer {
        cid: Cid,
        source: PeerError,
    },
    Entity {
        cid: Cid,
        source: EntityError,
    },
    NameAbsent {
        directory: Cid,
        name: String,
    },
    WrongKind {
        cid: Cid,
        expected: EntryKind,
        declared: EntryKind,
    },
}

/// Current charges, not RSS. `catalog_bytes` includes spare capacity and
/// room for one prompt location; add `reserved_bytes` during preparation.
/// Work reserves the peak through confirmation or checked result delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Status {
    pub joined: usize,
    pub joining: bool,
    pub leaving: usize,
    pub reads: usize,
    pub catalog_bytes: usize,
    pub reserved_bytes: usize,
    pub peak_catalog_bytes: usize,
    pub work_bytes: usize,
    pub peak_work_bytes: usize,
    pub cache: CacheUsage,
    pub alias_comparisons: u64,
    pub root_comparisons: u64,
    pub peer_requests: u64,
    pub in_flight: usize,
    pub received_bytes: u64,
}

/// A local observation, not a guarantee that the source is reachable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Detail {
    pub alias: String,
    pub root: Cid,
    pub generation: u64,
    pub root_cached: bool,
    pub cached_bytes: usize,
    pub reads: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Receipt {
    pub alias: String,
    pub root: Cid,
    pub generation: u64,
    pub already_joined: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Name([u8; MAX_ALIAS_BYTES]);

impl Name {
    fn parse(name: &str) -> Result<Self, Error> {
        if !safe_alias(name) {
            return Err(Error::InvalidAlias);
        }
        Ok(Self::checked(name))
    }

    fn checked(name: &str) -> Self {
        let mut bytes = [0; MAX_ALIAS_BYTES];
        bytes[..name.len()].copy_from_slice(name.as_bytes());
        Self(bytes)
    }

    fn as_str(&self) -> &str {
        str::from_utf8(&self.0)
            .expect("ASCII alias")
            .trim_end_matches('\0')
    }

    fn folded(mut self) -> Self {
        self.0.make_ascii_lowercase();
        self
    }
}

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Id {
    slot: usize,
    generation: u64,
}

#[derive(Clone, Copy)]
struct Route {
    peer: SocketAddr,
    policy: Policy,
}

struct Binding {
    name: Name,
    suffix_hint: (u64, usize),
    root: Cid,
    route: Route,
    generation: u64,
    named_at: u64,
    closing: bool,
    cached: usize,
}

struct Pending {
    name: Name,
    bytes: usize,
}

#[derive(Clone)]
struct Active {
    id: Id,
    cancel: CancellationToken,
    drained: CancellationToken,
}

struct State {
    limits: Limits,
    members: Members,
    generation: u64,
    pending: Option<Pending>,
    reads: [Option<Active>; READS],
    peak_catalog_bytes: usize,
    peak_work_bytes: usize,
    cache: Cache,
    requests: u64,
    in_flight: usize,
    received: u64,
}

impl State {
    fn reads(&self) -> usize {
        self.reads.iter().flatten().count()
    }

    fn work_bytes(&self) -> usize {
        self.reads() * READ_BYTES + usize::from(self.pending.is_some()) * VERIFY_BYTES
    }

    fn check_work(&mut self, bytes: usize) -> Result<(), Error> {
        let total = self
            .work_bytes()
            .checked_add(bytes)
            .filter(|&total| total <= self.limits.work_bytes)
            .ok_or(Error::Busy)?;
        self.peak_work_bytes = self.peak_work_bytes.max(total);
        Ok(())
    }

    fn detail(&self, slot: usize) -> Option<Detail> {
        let row = &self.members.rows[slot];
        (!row.closing).then(|| Detail {
            alias: row.name.as_str().to_owned(),
            root: row.root.clone(),
            generation: row.generation,
            root_cached: self.cache.contains(&row.root),
            cached_bytes: row.cached,
            reads: self
                .reads
                .iter()
                .flatten()
                .filter(|r| r.id.slot == slot)
                .count(),
        })
    }

    fn retire(&mut self, id: Id) {
        self.cache.release(&mut self.members.rows, id);
        self.members.retire(id.slot);
    }
}

/// The lock serializes only local transitions, never a fetch, drain, client
/// confirmation or page delivery. No driver is retained in this table.
pub struct Catalog(Mutex<State>);

impl Catalog {
    pub fn new(limits: Limits) -> Result<Self, Error> {
        let max = Limits::default();
        if !(CATALOG_BASE..=1 << 30).contains(&limits.catalog_bytes)
            || !(cache::BASE..=max.bookkeeping_bytes).contains(&limits.bookkeeping_bytes)
            || limits.cache_bytes > max.cache_bytes
            || limits.work_bytes > max.work_bytes
        {
            return Err(Error::InvalidLimits);
        }
        Ok(Self(Mutex::new(State {
            limits,
            members: Members::default(),
            generation: 0,
            pending: None,
            reads: Default::default(),
            peak_catalog_bytes: CATALOG_BASE,
            peak_work_bytes: 0,
            cache: Cache::new(),
            requests: 0,
            in_flight: 0,
            received: 0,
        })))
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.0.lock().expect("membership catalog poisoned")
    }

    pub fn status(&self) -> Status {
        let state = self.lock();
        Status {
            joined: state.members.visible.len(),
            joining: state.pending.is_some(),
            leaving: state.members.leaving(),
            reads: state.reads(),
            catalog_bytes: state.members.bytes(),
            reserved_bytes: state.pending.as_ref().map_or(0, |p| p.bytes),
            peak_catalog_bytes: state.peak_catalog_bytes,
            work_bytes: state.work_bytes(),
            peak_work_bytes: state.peak_work_bytes,
            cache: state.cache.usage(),
            alias_comparisons: state.members.alias_comparisons,
            root_comparisons: state.members.root_comparisons,
            peer_requests: state.requests,
            in_flight: state.in_flight,
            received_bytes: state.received,
        }
    }

    pub fn detail(&self, alias: &str) -> Option<Detail> {
        let mut state = self.lock();
        let slot = state.members.find(alias)?;
        state.detail(slot)
    }

    pub fn by_root(&self, root: &Cid) -> Option<Detail> {
        let mut state = self.lock();
        let slot = state.members.by_root(root)?;
        state.detail(slot)
    }

    /// Observe residency without taking a claim or changing eviction order.
    pub fn cached(&self, cid: &Cid) -> bool {
        self.lock().cache.contains(cid)
    }

    /// Establish a cold trial checkpoint without changing membership. Drop
    /// every claim on this object, but never evict a page in a live walk.
    pub fn evict(&self, cid: &Cid) -> Result<bool, Error> {
        let mut state = self.lock();
        let State { cache, members, .. } = &mut *state;
        cache.evict(&mut members.rows, cid)
    }

    pub fn aliases<'a>(&'a self, prefix: Option<&'a str>) -> Result<Aliases<'a>, Error> {
        if prefix.is_some_and(|p| !alias_prefix(p)) {
            return Err(Error::InvalidAlias);
        }
        Ok(Aliases {
            owner: self,
            prefix: prefix.unwrap_or(""),
            revision: self.lock().members.revision,
            after: None,
        })
    }

    /// Only a checked public loopback link can enter admission. Explicit
    /// collisions take precedence; a repeat otherwise costs no verifier,
    /// capacity, claim or peer request, and never changes the original route.
    pub async fn prepare(
        &self,
        source: &dyn Source,
        link: &PublicLink,
        requested: Option<&str>,
    ) -> Result<Proposal<'_>, Error> {
        let route = Route::checked(source, link.peer())?;
        let requested = requested.map(Name::parse).transpose()?;
        let root = link.root();
        let (receipt, local) = {
            let mut state = self.lock();
            let members = &mut state.members;
            if let Some(name) = requested
                && let Some(slot) = members.owner(name)
                && members.rows[slot].root != *root
            {
                return Err(Error::AliasTaken);
            }
            if let Some(slot) = members.by_root(root) {
                let row = &members.rows[slot];
                if row.closing {
                    return Err(Error::Busy);
                }
                return Ok(Proposal {
                    owner: self,
                    receipt: Receipt {
                        alias: row.name.as_str().to_owned(),
                        root: root.clone(),
                        generation: row.generation,
                        already_joined: true,
                    },
                    change: Change::Existing {
                        slot,
                        named_at: row.named_at,
                    },
                });
            }
            if state.pending.is_some() || state.limits.cache_bytes == 0 {
                return Err(Error::Busy);
            }
            let bytes = state.members.reservation(root, state.limits)?;
            let generation = state.generation.checked_add(1).ok_or(Error::CatalogFull)?;
            state.check_work(VERIFY_BYTES)?;
            let name = requested.unwrap_or_else(|| state.members.suggest(link));
            state.generation = generation;
            state.pending = Some(Pending { name, bytes });
            state.peak_catalog_bytes = state.peak_catalog_bytes.max(state.members.bytes() + bytes);
            let receipt = Receipt {
                alias: name.as_str().to_owned(),
                root: root.clone(),
                generation,
                already_joined: false,
            };
            (receipt, state.cache.lookup(root))
        };
        let reservation = Reservation {
            owner: self,
            armed: true,
        };
        let raw = match local {
            Some(bytes) => bytes,
            None => self.fetch(source, route, None, root).await?,
        };
        Directory::decode(
            &ObjectRef::public(root.clone()),
            &raw,
            FormatPolicy::AllowDraft,
        )
        .map_err(|source| Error::Entity {
            cid: root.clone(),
            source,
        })?;
        Ok(Proposal {
            owner: self,
            receipt,
            change: Change::Add {
                reservation,
                route,
                raw,
            },
        })
    }

    pub fn rename(&self, alias: &str, new: &str) -> Result<(), Error> {
        Name::parse(alias)?;
        let name = Name::parse(new)?;
        let mut state = self.lock();
        let slot = state.members.find(alias).ok_or(Error::NotJoined)?;
        if state.members.rows[slot].name == name {
            return Ok(());
        }
        if state.members.owner(name).is_some_and(|other| other != slot) {
            return Err(Error::AliasTaken);
        }
        if state
            .pending
            .as_ref()
            .is_some_and(|p| p.name.folded() == name.folded())
        {
            return Err(Error::Busy);
        }
        state.members.rename(slot, name);
        Ok(())
    }

    /// Hide the name before waking work. The last permit retires the
    /// generation even if the client waiting for acknowledgement disconnects.
    pub async fn leave(&self, alias: &str) -> Result<(), Error> {
        Name::parse(alias)?;
        let reads = {
            let mut state = self.lock();
            let slot = state.members.find(alias).ok_or(Error::NotJoined)?;
            let id = Id {
                slot,
                generation: state.members.rows[slot].generation,
            };
            state.members.close(slot);
            let reads: Vec<_> = state
                .reads
                .iter()
                .flatten()
                .filter(|r| r.id == id)
                .cloned()
                .collect();
            if reads.is_empty() {
                state.retire(id);
            }
            reads
        };
        for read in &reads {
            read.cancel.cancel();
        }
        for read in reads {
            read.drained.cancelled().await;
        }
        Ok(())
    }
}

struct Reservation<'a> {
    owner: &'a Catalog,
    armed: bool,
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.owner.lock().pending = None;
        }
    }
}

enum Change<'a> {
    Existing {
        slot: usize,
        named_at: u64,
    },
    Add {
        reservation: Reservation<'a>,
        route: Route,
        raw: Arc<[u8]>,
    },
}

/// Uncommitted results hold no cache claim. Dropping a new proposal
/// releases its verifier, alias and metadata reservation together.
pub struct Proposal<'a> {
    owner: &'a Catalog,
    receipt: Receipt,
    change: Change<'a>,
}

impl Proposal<'_> {
    pub fn receipt(&self) -> &Receipt {
        &self.receipt
    }

    pub fn commit(self) -> Result<Receipt, Error> {
        let Self {
            owner,
            receipt,
            change,
        } = self;
        match change {
            Change::Existing { slot, named_at } => {
                let state = owner.lock();
                let id = Id {
                    slot,
                    generation: receipt.generation,
                };
                if !state.members.active(id) || state.members.rows[slot].named_at != named_at {
                    return Err(Error::Changed);
                }
            }
            Change::Add {
                mut reservation,
                route,
                raw,
            } => {
                let mut state = owner.lock();
                let State {
                    members,
                    cache,
                    limits,
                    pending,
                    ..
                } = &mut *state;
                let name = pending.as_ref().expect("live reservation").name;
                members.reservation(&receipt.root, *limits)?;
                let plan = cache
                    .plan(None, &receipt.root, raw.len(), *limits)?
                    .ok_or(Error::Busy)?;
                let id = members.add(Binding {
                    name,
                    suffix_hint: (0, 2),
                    root: receipt.root.clone(),
                    route,
                    generation: receipt.generation,
                    named_at: 0,
                    closing: false,
                    cached: 0,
                })?;
                cache.install(plan, &mut members.rows, id, &receipt.root, raw);
                *pending = None;
                reservation.armed = false;
            }
        }
        Ok(receipt)
    }
}

/// Pull at most 128 complete names at once. Require the `None` end marker;
/// a revision change even after the last data page invalidates the listing.
pub struct Aliases<'a> {
    owner: &'a Catalog,
    prefix: &'a str,
    revision: u64,
    after: Option<Name>,
}

impl Aliases<'_> {
    pub fn next_page(&mut self) -> Result<Option<Vec<String>>, Error> {
        let state = self.owner.lock();
        let members = &state.members;
        if self.revision != members.revision {
            return Err(Error::Changed);
        }
        let start = members.visible.partition_point(|&i| {
            let name = members.rows[i].name;
            match self.after {
                None => name.as_str() < self.prefix,
                Some(last) => name <= last,
            }
        });
        let mut page = Vec::new();
        for &slot in members.visible[start..].iter().take(128) {
            let name = members.rows[slot].name;
            if !name.as_str().starts_with(self.prefix) {
                break;
            }
            page.push(name.as_str().to_owned());
            self.after = Some(name);
        }
        Ok((!page.is_empty()).then_some(page))
    }
}
