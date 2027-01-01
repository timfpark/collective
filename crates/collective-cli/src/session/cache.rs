//! One volatile store for joined readers. Hosts may look up verified bytes
//! here, but only this index admits them, after a read or a confirmed join.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::sync::Arc;

use collective_object::Cid;
use collective_storage::{LocalStore, MemoryLocalStore};
use tokio::sync::Mutex;

use super::{Rejection, Reply, readers::SLOTS};

pub(super) struct Cache {
    pub(super) store: Arc<MemoryLocalStore>,
    index: Mutex<Index>,
}

#[derive(Clone, Copy, Default)]
pub(super) struct Usage {
    pub(super) total: u64,
    pub(super) readers: [u64; SLOTS],
}

#[derive(Default)]
struct Index {
    objects: BTreeMap<Cid, Entry>,
    oldest: BTreeMap<u64, Cid>,
    tick: u64,
    usage: Usage,
    #[cfg(feature = "membership-trial")]
    hits: u64,
    #[cfg(feature = "membership-trial")]
    evictions: u64,
}

struct Entry {
    bytes: u64,
    touched: u64,
    readers: [bool; SLOTS],
    // The index owns one handle. Each read holds another until it finishes
    // or is cancelled, independent of the longer-lived reader claims.
    pin: Rc<()>,
}

impl Cache {
    #[cfg(feature = "membership-trial")]
    pub(super) async fn trial_evict(&self, cid: &Cid) -> Reply<()> {
        let mut index = self.index.lock().await;
        let entry = index.objects.get(cid).ok_or(Rejection::NotHeld)?;
        if Rc::strong_count(&entry.pin) != 1 {
            return Err(Rejection::Busy);
        }
        self.remove(&mut index, cid).await?;
        index.evictions += 1;
        Ok(())
    }

    #[cfg(feature = "membership-trial")]
    pub(super) async fn trial_usage(&self) -> (usize, usize, usize, u64, u64) {
        let index = self.index.lock().await;
        let claims = index
            .objects
            .values()
            .map(|e| e.readers.iter().filter(|&&r| r).count())
            .sum();
        let pins = index
            .objects
            .values()
            .map(|e| Rc::strong_count(&e.pin) - 1)
            .sum();
        (
            index.objects.len(),
            claims,
            pins,
            index.hits,
            index.evictions,
        )
    }

    pub(super) fn new(limit: u64) -> Self {
        Self {
            store: Arc::new(MemoryLocalStore::new(limit)),
            index: Mutex::default(),
        }
    }

    pub(super) async fn usage(&self) -> Usage {
        self.index.lock().await.usage
    }

    /// Record use of a verified object. `None` means the read may continue
    /// uncached, but a proposed root must not be committed. No network work
    /// or client confirmation runs under the index lock.
    pub(super) async fn admit(
        &self,
        slot: usize,
        cid: &Cid,
        raw: Arc<[u8]>,
    ) -> Reply<Option<Rc<()>>> {
        let mut index = self.index.lock().await;
        let bytes = raw.len() as u64;
        if !index.objects.contains_key(cid) {
            let free = self.store.budget_bytes() - index.usage.total;
            let Some(victims) = index.victims(bytes.saturating_sub(free)) else {
                return Ok(None);
            };
            for victim in victims {
                self.remove(&mut index, &victim).await?;
                #[cfg(feature = "membership-trial")]
                {
                    index.evictions += 1;
                }
            }
            self.store
                .put_object(cid, raw)
                .await
                .map_err(|_| Rejection::Failed)?;
            index.usage.total += bytes;
        } else {
            #[cfg(feature = "membership-trial")]
            {
                index.hits += 1;
            }
        }
        Ok(Some(index.touch(slot, cid, bytes)))
    }

    /// Called only after the slot's reads have drained, before slot reuse.
    pub(super) async fn release(&self, slot: usize) -> Reply<()> {
        let mut index = self.index.lock().await;
        let mut unclaimed = Vec::new();
        for (cid, entry) in &mut index.objects {
            if entry.readers[slot] {
                entry.readers[slot] = false;
                if !entry.readers.contains(&true) {
                    unclaimed.push(cid.clone());
                }
            }
        }
        index.usage.readers[slot] = 0;
        for cid in unclaimed {
            self.remove(&mut index, &cid).await?;
        }
        Ok(())
    }

    async fn remove(&self, index: &mut Index, cid: &Cid) -> Reply<()> {
        self.store
            .delete_object(cid)
            .await
            .map_err(|_| Rejection::Failed)?;
        let entry = index.objects.remove(cid).expect("indexed cache victim");
        index.oldest.remove(&entry.touched);
        index.usage.total -= entry.bytes;
        for (used, claimed) in index.usage.readers.iter_mut().zip(entry.readers) {
            if claimed {
                *used -= entry.bytes;
            }
        }
        Ok(())
    }
}

impl Index {
    // Plan the entire eviction before removing anything, including when a
    // large read has protected nearly the whole cache.
    fn victims(&self, mut needed: u64) -> Option<Vec<Cid>> {
        let mut victims = Vec::new();
        for cid in self.oldest.values() {
            if needed == 0 {
                break;
            }
            let entry = &self.objects[cid];
            if Rc::strong_count(&entry.pin) == 1 {
                victims.push(cid.clone());
                needed = needed.saturating_sub(entry.bytes);
            }
        }
        (needed == 0).then_some(victims)
    }

    fn touch(&mut self, slot: usize, cid: &Cid, bytes: u64) -> Rc<()> {
        self.tick += 1;
        let entry = self.objects.entry(cid.clone()).or_insert_with(|| Entry {
            bytes,
            touched: 0,
            readers: [false; SLOTS],
            pin: Rc::new(()),
        });
        self.oldest.remove(&entry.touched);
        entry.touched = self.tick;
        self.oldest.insert(entry.touched, cid.clone());
        if !entry.readers[slot] {
            entry.readers[slot] = true;
            self.usage.readers[slot] += entry.bytes;
        }
        Rc::clone(&entry.pin)
    }
}
