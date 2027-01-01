//! One raw object per CID. The two sorted orders of the same sparse claims
//! let leave visit one generation and eviction visit one object's users.

use std::sync::Arc;

use collective_object::Cid;

use super::index::{Slots, allocated, growth, reserve};
use super::{Binding, Error, Id, Limits, READS};
use crate::draft::{MAX_PATH_COMPONENTS, file::MAX_FILE_PARTS};

const WALK: usize = MAX_PATH_COMPONENTS + 1 + MAX_FILE_PARTS;
pub(super) const BASE: usize = size_of::<Cache>() + READS * WALK * size_of::<usize>();

struct Object {
    cid: Cid,
    raw: Arc<[u8]>,
    touched: u64,
    claims: usize,
    in_use: usize,
}

// Boxed canonical CID and the reference counts and padding of Arc<[u8]>.
// The slice itself is charged separately against the raw-byte budget.
fn overhead(cid: &Cid, len: usize) -> usize {
    let word = size_of::<usize>();
    cid.as_canonical_bytes().len() + 2 * word + (len.next_multiple_of(word) - len)
}

#[derive(Default)]
pub(super) struct Cache {
    objects: Slots<Object>,
    by_cid: Vec<usize>,
    oldest: Vec<(u64, usize)>,
    claims: Vec<(Id, usize)>,
    users: Vec<(usize, Id)>,
    pins: [Vec<usize>; READS],
    tick: u64,
    overhead: usize,
    peak_bookkeeping: usize,
    raw_bytes: usize,
    hits: u64,
    evictions: u64,
    bypasses: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CacheUsage {
    pub objects: usize,
    pub claims: usize,
    pub pins: usize,
    pub raw_bytes: usize,
    pub bookkeeping_bytes: usize,
    /// Peak charge including both old and replacement index capacity.
    pub peak_bookkeeping_bytes: usize,
    pub hits: u64,
    pub evictions: u64,
    pub bypasses: u64,
}

pub(super) struct Admission {
    resident: Option<usize>,
    new_claim: bool,
    victims: usize,
}

impl Cache {
    pub fn new() -> Self {
        Self {
            pins: std::array::from_fn(|_| Vec::with_capacity(WALK)),
            peak_bookkeeping: BASE,
            ..Self::default()
        }
    }

    fn bytes(&self) -> usize {
        BASE + self.objects.allocated()
            + allocated(&self.by_cid)
            + allocated(&self.oldest)
            + allocated(&self.claims)
            + allocated(&self.users)
            + self.overhead
    }

    pub fn usage(&self) -> CacheUsage {
        CacheUsage {
            objects: self.by_cid.len(),
            claims: self.claims.len(),
            pins: self.pins.iter().map(Vec::len).sum(),
            raw_bytes: self.raw_bytes,
            bookkeeping_bytes: self.bytes(),
            peak_bookkeeping_bytes: self.peak_bookkeeping,
            hits: self.hits,
            evictions: self.evictions,
            bypasses: self.bypasses,
        }
    }

    fn find(&self, cid: &Cid) -> Result<usize, usize> {
        self.by_cid
            .binary_search_by(|&i| self.objects[i].cid.cmp(cid))
    }

    pub fn contains(&self, cid: &Cid) -> bool {
        self.find(cid).is_ok()
    }

    pub fn evict(&mut self, bindings: &mut Slots<Binding>, cid: &Cid) -> Result<bool, Error> {
        let Ok(at) = self.find(cid) else {
            return Ok(false);
        };
        let slot = self.by_cid[at];
        if self.objects[slot].in_use != 0 {
            return Err(Error::Busy);
        }
        self.remove(bindings, slot);
        self.evictions += 1;
        Ok(true)
    }

    // A provisional join must not take a claim or change recency.
    pub fn lookup(&mut self, cid: &Cid) -> Option<Arc<[u8]>> {
        let at = self.find(cid).ok()?;
        self.hits += 1;
        Some(self.objects[self.by_cid[at]].raw.clone())
    }

    /// Establish that all changes fit before the first eviction. A new
    /// binding has no ID yet and must always pay for a claim.
    pub fn plan(
        &mut self,
        user: Option<Id>,
        cid: &Cid,
        len: usize,
        limits: Limits,
    ) -> Result<Option<Admission>, Error> {
        if len > limits.cache_bytes {
            return Ok(None);
        }
        let resident = self.find(cid).ok().map(|at| self.by_cid[at]);
        let new_claim = match (user, resident) {
            (Some(id), Some(i)) => self.claims.binary_search(&(id, i)).is_err(),
            _ => true,
        };
        let mut count = self.by_cid.len() + usize::from(resident.is_none());
        let mut claims = self.claims.len() + usize::from(new_claim);
        let mut raw = self.raw_bytes;
        let mut extra = 0;
        if resident.is_none() {
            raw += len;
            extra = overhead(cid, len);
        }
        let mut victims = 0;
        let mut candidates = self
            .oldest
            .iter()
            .filter(|&&(_, i)| self.objects[i].in_use == 0);
        loop {
            let growth = self.objects.growth(count)
                + growth(&self.by_cid, count)
                + growth(&self.oldest, count)
                + growth(&self.claims, claims)
                + growth(&self.users, claims);
            if raw <= limits.cache_bytes
                && let Some(total) = self.bytes().checked_add(growth + extra)
                && total <= limits.bookkeeping_bytes
            {
                self.peak_bookkeeping = self.peak_bookkeeping.max(total);
                break;
            }
            // Never evict a shared hit or silently use it without a claim.
            if resident.is_some() {
                return Err(Error::Busy);
            }
            let Some(&(_, i)) = candidates.next() else {
                return Ok(None);
            };
            let victim = &self.objects[i];
            raw -= victim.raw.len();
            extra = extra.saturating_sub(overhead(&victim.cid, victim.raw.len()));
            claims -= victim.claims;
            count -= 1;
            victims += 1;
        }
        self.objects.reserve(count)?;
        reserve(&mut self.by_cid, count)?;
        reserve(&mut self.oldest, count)?;
        reserve(&mut self.claims, claims)?;
        reserve(&mut self.users, claims)?;
        Ok(Some(Admission {
            resident,
            new_claim,
            victims,
        }))
    }

    /// No wait or fallible admission between planning and installing.
    pub fn install(
        &mut self,
        plan: Admission,
        bindings: &mut Slots<Binding>,
        id: Id,
        cid: &Cid,
        raw: Arc<[u8]>,
    ) -> usize {
        for _ in 0..plan.victims {
            let &(_, i) = self
                .oldest
                .iter()
                .find(|&&(_, i)| self.objects[i].in_use == 0)
                .expect("planned victim");
            self.remove(bindings, i);
            self.evictions += 1;
        }
        self.tick += 1;
        let slot = if let Some(i) = plan.resident {
            self.remove_touch(i);
            self.objects[i].touched = self.tick;
            i
        } else {
            let at = self.find(cid).expect_err("new object");
            self.raw_bytes += raw.len();
            self.overhead += overhead(cid, raw.len());
            let i = self.objects.insert(Object {
                cid: cid.clone(),
                raw,
                touched: self.tick,
                claims: 0,
                in_use: 0,
            });
            self.by_cid.insert(at, i);
            i
        };
        self.oldest.push((self.tick, slot));
        if plan.new_claim {
            let at = self
                .claims
                .binary_search(&(id, slot))
                .expect_err("new claim");
            self.claims.insert(at, (id, slot));
            let at = self.users.binary_search(&(slot, id)).expect_err("new user");
            self.users.insert(at, (slot, id));
            self.objects[slot].claims += 1;
            bindings[id.slot].cached += self.objects[slot].raw.len();
        }
        slot
    }

    pub fn hold(
        &mut self,
        bindings: &mut Slots<Binding>,
        id: Id,
        read: usize,
        cid: &Cid,
        raw: &Arc<[u8]>,
        limits: Limits,
    ) -> Result<(), Error> {
        if self.pins[read].len() == WALK {
            return Err(Error::Busy);
        }
        if let Some(plan) = self.plan(Some(id), cid, raw.len(), limits)? {
            let slot = self.install(plan, bindings, id, cid, raw.clone());
            self.pins[read].push(slot);
            self.objects[slot].in_use += 1;
        } else {
            self.bypasses += 1;
        }
        Ok(())
    }

    pub fn unpin(&mut self, read: usize) {
        for slot in self.pins[read].drain(..) {
            self.objects[slot].in_use -= 1;
        }
    }

    fn remove_touch(&mut self, slot: usize) {
        let at = self
            .oldest
            .binary_search(&(self.objects[slot].touched, slot));
        self.oldest.remove(at.expect("resident object"));
    }

    fn unclaim(&mut self, bindings: &mut Slots<Binding>, id: Id, slot: usize) {
        let at = self.claims.binary_search(&(id, slot)).expect("claim");
        self.claims.remove(at);
        let at = self.users.binary_search(&(slot, id)).expect("user");
        self.users.remove(at);
        self.objects[slot].claims -= 1;
        bindings[id.slot].cached -= self.objects[slot].raw.len();
    }

    fn remove(&mut self, bindings: &mut Slots<Binding>, slot: usize) {
        debug_assert_eq!(self.objects[slot].in_use, 0);
        let at = self.users.partition_point(|&(i, _)| i < slot);
        while let Some(&(i, id)) = self.users.get(at)
            && i == slot
        {
            self.unclaim(bindings, id, slot);
        }
        self.remove_touch(slot);
        let at = self.find(&self.objects[slot].cid).expect("resident object");
        self.by_cid.remove(at);
        let removed = self.objects.remove(slot);
        self.raw_bytes -= removed.raw.len();
        self.overhead -= overhead(&removed.cid, removed.raw.len());
    }

    pub fn release(&mut self, bindings: &mut Slots<Binding>, id: Id) {
        let at = self.claims.partition_point(|&(user, _)| user < id);
        while let Some(&(user, slot)) = self.claims.get(at)
            && user == id
        {
            self.unclaim(bindings, id, slot);
            if self.objects[slot].claims == 0 {
                self.remove(bindings, slot);
            }
        }
    }
}
