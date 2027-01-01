//! The owner serializes only catalog transitions. A generation's final worker
//! retires it, even if the client waiting for withdrawal has already gone.

use std::cell::OnceCell;
use std::io;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};

use collective_fs::draft::MAX_PATH_BYTES;
use collective_fs::draft::snapshot::SnapshotLimits;
use collective_http::LoopbackTcpListener;
use collective_object::Cid;
use collective_runtime::{CancellationToken, DeterministicRng, DropGuard, RngSource};
use collective_tokio::os_rng_source;
use collective_transport::TransportError;

use super::{Consent, Review, peer, tree::Tree};
use crate::control::{OfferId, Rejection, Reply};
use crate::import::LIMITS;
use crate::link::{PublicLink, safe_alias};
use crate::session::status::{ActiveShare, Shares, Sharing};
use crate::session::{STORE_BYTES, tor_only};

#[cfg(test)]
mod tests;

pub(in crate::session) const SLOTS: usize = 4;
pub(in crate::session) const METADATA: u64 = 4 << 20;
const TEMPORARY: u64 = 128 << 20;
const AUDIENCE: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

fn charge(used: u64, addition: u64, limit: u64) -> Reply<u64> {
    used.checked_add(addition)
        .filter(|&total| total <= limit)
        .ok_or(Rejection::ShareLimit)
}

/// Reserve the peak, not just the eventual deduplicated file bytes. Allow
/// two input maps (including 2 KiB per entry for scan nodes, names and map
/// overhead), two framed batches, and 8 MiB for codec scratch and IPC.
fn preparation(limits: SnapshotLimits) -> Reply<u64> {
    let entries = u64::try_from(limits.max_entries).map_err(|_| Rejection::ShareLimit)?;
    let paths = entries
        .checked_mul(MAX_PATH_BYTES as u64 + 2048)
        .ok_or(Rejection::ShareLimit)?;
    let mut peak = 8 << 20;
    for _ in 0..2 {
        peak = charge(peak, paths, TEMPORARY)?;
        peak = charge(peak, limits.max_content_bytes, TEMPORARY)?;
        peak = charge(peak, STORE_BYTES + METADATA, TEMPORARY)?;
    }
    Ok(peak)
}

#[derive(Default)]
struct Usage {
    stored: u64,
    metadata: u64,
}

impl Usage {
    fn record(&mut self, name: &str) -> Reply<()> {
        // Fixed reservation for this slot's record, route, leases and link.
        self.metadata = charge(self.metadata, 4096 + name.len() as u64, METADATA)?;
        Ok(())
    }

    fn tree(&mut self, tree: &Tree, previous: &[Entry]) -> Reply<()> {
        self.metadata = charge(
            self.metadata,
            size_of_val(tree.claims()) as u64 + tree.root().as_canonical_bytes().len() as u64,
            METADATA,
        )?;
        for (cid, raw) in tree.claims() {
            self.metadata = charge(
                self.metadata,
                cid.as_canonical_bytes().len() as u64,
                METADATA,
            )?;
            if shared(previous, cid).is_none() {
                self.metadata = charge(self.metadata, (2 * size_of::<usize>()) as u64, METADATA)?;
                self.stored = charge(self.stored, raw.len() as u64, STORE_BYTES)?;
            }
        }
        Ok(())
    }
}

fn shared<'a>(entries: &'a [Entry], cid: &Cid) -> Option<&'a Arc<[u8]>> {
    entries
        .iter()
        .find_map(|entry| entry.tree.as_ref()?.get(cid))
}

enum Phase {
    Reserved,
    Prepared,
    Active(PublicLink),
    Draining,
}

struct Entry {
    id: OfferId,
    name: String,
    phase: Phase,
    tree: Option<Arc<Tree>>,
    stop: CancellationToken,
    retired: CancellationToken,
}

impl Entry {
    fn drain(&mut self) -> CancellationToken {
        self.phase = Phase::Draining;
        self.stop.cancel();
        self.retired.clone()
    }
}

struct Table {
    instance: [u8; 16],
    generation: u64,
    entries: Vec<Entry>,
    preparing: Option<OfferId>,
    closing: bool,
    standalone: Option<Arc<DropGuard>>,
}

impl Table {
    fn active_count(&self) -> usize {
        self.entries
            .iter()
            .filter(|e| matches!(e.phase, Phase::Active(_)))
            .count()
    }

    fn find(&mut self, id: OfferId) -> Reply<&mut Entry> {
        self.entries
            .iter_mut()
            .find(|e| e.id == id)
            .ok_or(Rejection::Conflict)
    }

    // At most four sorted indexes. Recounting avoids transferring a byte
    // charge when the first claimant goes away during another offer's review.
    fn usage(&self) -> Reply<Usage> {
        let mut usage = Usage::default();
        for (i, entry) in self.entries.iter().enumerate() {
            usage.record(&entry.name)?;
            if let Some(tree) = &entry.tree {
                usage.tree(tree, &self.entries[..i])?;
            }
        }
        Ok(usage)
    }

    fn approved(&mut self, id: OfferId, consent: &Consent) -> Reply<&mut Entry> {
        if tor_only() {
            return Err(Rejection::TorOnly);
        }
        if self.closing || self.preparing != Some(id) {
            return Err(Rejection::Conflict);
        }
        self.usage()?;
        let entry = self.find(id)?;
        let review = &consent.0;
        if !matches!(entry.phase, Phase::Prepared)
            || entry.stop.is_cancelled()
            || review.id != id
            || review.name != entry.name
            || entry
                .tree
                .as_ref()
                .is_none_or(|tree| tree.root() != &review.root)
        {
            return Err(Rejection::Conflict);
        }
        Ok(entry)
    }
}

pub(in crate::session) struct Catalog {
    table: Arc<Mutex<Table>>,
    server: OnceCell<peer::Server>,
}

/// Held by preparation (including blocking jobs), the listener, accepted
/// connections and reply guards, but never by the table itself.
pub(super) struct Work {
    table: Arc<Mutex<Table>>,
    pub id: OfferId,
    pub stop: CancellationToken,
}

impl Work {
    pub fn active(&self, tree: &Arc<Tree>) -> bool {
        let mut table = self.table.lock().expect("share catalog poisoned");
        !table.closing
            && table.find(self.id).is_ok_and(|entry| {
                matches!(entry.phase, Phase::Active(_))
                    && entry.tree.as_ref().is_some_and(|t| Arc::ptr_eq(t, tree))
            })
    }
}

impl Drop for Work {
    fn drop(&mut self) {
        let mut table = self.table.lock().expect("share catalog poisoned");
        let index = table
            .entries
            .iter()
            .position(|e| e.id == self.id)
            .expect("live generation");
        let entry = table.entries.swap_remove(index);
        if table.preparing == Some(self.id) {
            table.preparing = None;
        }
        entry.stop.cancel();
        drop(entry.tree);
        entry.retired.cancel();
        if table.entries.is_empty() && table.standalone.take().is_some() {
            table.closing = true;
        }
    }
}

pub(super) struct Reservation<'a> {
    catalog: &'a Catalog,
    pub work: Arc<Work>,
}

impl Catalog {
    pub(in crate::session) fn new() -> Reply<Self> {
        let mut instance = [0; 16];
        os_rng_source()
            .map_err(|_| Rejection::Failed)?
            .substream("snapshot-owner")
            .fill_bytes(&mut instance);
        Ok(Self {
            table: Arc::new(Mutex::new(Table {
                instance,
                generation: 0,
                entries: Vec::with_capacity(SLOTS),
                preparing: None,
                closing: false,
                standalone: None,
            })),
            server: OnceCell::new(),
        })
    }

    pub(in crate::session) fn close_on_empty(&self, done: &CancellationToken) {
        self.table
            .lock()
            .expect("share catalog poisoned")
            .standalone = Some(Arc::new(done.drop_guard()));
    }

    pub(in crate::session) fn has_served(&self) -> bool {
        self.server.get().is_some()
    }

    pub(super) fn reserve(&self, name: &str) -> Reply<Reservation<'_>> {
        if !safe_alias(name) {
            return Err(Rejection::Malformed);
        }
        if tor_only() {
            return Err(Rejection::TorOnly);
        }
        let mut table = self.table.lock().expect("share catalog poisoned");
        if table.closing {
            return Err(Rejection::Unsupported);
        }
        if table
            .entries
            .iter()
            .any(|e| e.name.eq_ignore_ascii_case(name))
        {
            return Err(Rejection::Conflict);
        }
        if table.entries.len() == SLOTS {
            return Err(Rejection::ShareLimit);
        }
        if table.preparing.is_some() {
            return Err(Rejection::Busy);
        }
        preparation(LIMITS)?;
        table.usage()?.record(name)?;
        table.generation = table
            .generation
            .checked_add(1)
            .ok_or(Rejection::ShareLimit)?;
        let id = OfferId::new(table.instance, table.generation);
        let stop = CancellationToken::new();
        table.preparing = Some(id);
        table.entries.push(Entry {
            id,
            name: name.into(),
            phase: Phase::Reserved,
            tree: None,
            stop: stop.clone(),
            retired: CancellationToken::new(),
        });
        Ok(Reservation {
            catalog: self,
            work: Arc::new(Work {
                table: self.table.clone(),
                id,
                stop,
            }),
        })
    }

    /// Resolve once, before COMMIT. A closing entry still occupies its name
    /// and counts against the bare command's single-entry requirement.
    pub(super) fn select(&self, name: Option<&str>) -> Reply<Option<OfferId>> {
        let table = self.table.lock().expect("share catalog poisoned");
        let entry = match (name, table.entries.as_slice()) {
            (None, []) => return Ok(None),
            (None, [entry]) => entry,
            (None, _) => return Err(Rejection::Conflict),
            (Some(name), entries) => entries
                .iter()
                .find(|entry| entry.name == name)
                .ok_or(Rejection::Conflict)?,
        };
        if table.closing || matches!(entry.phase, Phase::Draining) {
            return Err(Rejection::Conflict);
        }
        Ok(Some(entry.id))
    }

    pub(in crate::session) fn status(&self) -> Reply<Shares> {
        let table = self.table.lock().expect("share catalog poisoned");
        let usage = table.usage()?;
        let mut shares = Shares {
            stored: usage.stored,
            metadata: usage.metadata,
            ..Shares::default()
        };
        for entry in &table.entries {
            match &entry.phase {
                Phase::Reserved | Phase::Prepared => shares.pending = true,
                Phase::Draining => shares.draining += 1,
                Phase::Active(link) => shares.active.push(ActiveShare {
                    link: link.clone(),
                    bytes: entry
                        .tree
                        .as_ref()
                        .ok_or(Rejection::Failed)?
                        .encoded_bytes(),
                }),
            }
        }
        shares
            .active
            .sort_by(|a, b| a.link.name().cmp(b.link.name()));
        Ok(shares)
    }

    pub(in crate::session) fn activity(&self) -> Sharing {
        let table = self.table.lock().expect("share catalog poisoned");
        Sharing::new(
            table.entries.len(),
            table.active_count() != 0,
            table
                .entries
                .iter()
                .any(|e| matches!(e.phase, Phase::Reserved | Phase::Prepared)),
        )
    }

    pub(super) fn counts(&self) -> (usize, usize) {
        let table = self.table.lock().expect("share catalog poisoned");
        (table.active_count(), table.entries.len())
    }

    pub(super) async fn withdraw(&self, id: OfferId, require_sole: bool) -> Reply<bool> {
        // Let the outstanding exchange return its shutdown receipt before
        // the owner's empty-catalog fallback can win. On timeout the last
        // worker still closes the catalog and wakes the owner.
        let (active, retired, _owner) = {
            let mut table = self.table.lock().expect("share catalog poisoned");
            if table.closing || (require_sole && table.entries.len() != 1) {
                return Err(Rejection::Conflict);
            }
            let owner = table.standalone.clone();
            let entry = table.find(id)?;
            let active = match entry.phase {
                Phase::Draining => return Err(Rejection::Conflict),
                Phase::Active(_) => true,
                Phase::Reserved | Phase::Prepared => false,
            };
            (active, entry.drain(), owner)
        };
        retired.cancelled().await;
        Ok(active)
    }

    fn close(&self) -> (usize, Vec<CancellationToken>) {
        let mut table = self.table.lock().expect("share catalog poisoned");
        table.closing = true;
        let active = table.active_count();
        (active, table.entries.iter_mut().map(Entry::drain).collect())
    }

    pub(in crate::session) async fn shutdown(mut self) -> io::Result<usize> {
        let (count, retiring) = self.close();
        if let Some(server) = self.server.take() {
            server.shutdown().await?;
        }
        for retired in retiring {
            retired.cancelled().await;
        }
        Ok(count)
    }
}

impl Drop for Catalog {
    fn drop(&mut self) {
        self.close();
    }
}

impl Reservation<'_> {
    /// Check and reserve all incremental charges before changing the record.
    /// A staged claim keeps bytes alive but cannot answer a request.
    pub fn stage(&self, review: &Review, mut tree: Tree) -> Reply<()> {
        if &review.root != tree.root() {
            return Err(Rejection::Failed);
        }
        let mut table = self.work.table.lock().expect("share catalog poisoned");
        let id = self.work.id;
        let entry = table.find(id)?;
        if review.id != id || review.name != entry.name || !matches!(entry.phase, Phase::Reserved) {
            return Err(Rejection::Conflict);
        }
        table.usage()?.tree(&tree, &table.entries)?;
        tree.deduplicate(|cid| shared(&table.entries, cid))?;
        let entry = table.find(id)?;
        entry.tree = Some(Arc::new(tree));
        entry.phase = Phase::Prepared;
        Ok(())
    }

    pub async fn activate(
        self,
        consent: Consent,
        bind: impl AsyncFnOnce(IpAddr) -> Result<LoopbackTcpListener, TransportError>,
    ) -> Reply<Arc<peer::Grant>> {
        let id = self.work.id;
        self.work
            .table
            .lock()
            .expect("share catalog poisoned")
            .approved(id, &consent)?;
        let listener = tokio::select! {
            biased;
            () = self.work.stop.cancelled() => return Err(Rejection::Conflict),
            result = bind(AUDIENCE) => result.map_err(|_| Rejection::Failed)?,
        };
        if listener.local_addr().ip() != AUDIENCE {
            return Err(Rejection::Failed);
        }
        let mut table = self.work.table.lock().expect("share catalog poisoned");
        let entry = table.approved(id, &consent)?;
        let tree = entry.tree.as_ref().ok_or(Rejection::Conflict)?;
        let link = PublicLink::new(tree.root().clone(), &entry.name, listener.local_addr())
            .map_err(|_| Rejection::Failed)?;
        let grant = self.catalog.server.get_or_init(peer::Server::new).add(
            listener,
            link.clone(),
            tree.clone(),
            self.work.clone(),
        )?;
        entry.phase = Phase::Active(link);
        table.preparing = None;
        Ok(grant)
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        let mut table = self.work.table.lock().expect("share catalog poisoned");
        if let Ok(entry) = table.find(self.work.id)
            && matches!(entry.phase, Phase::Reserved | Phase::Prepared)
        {
            entry.drain();
        }
    }
}
