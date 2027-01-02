//! Deterministic model of the preview's eight fixed reader slots. The CLI's
//! Tokio owner cannot run in the simulator. Keep this arm independent of the
//! candidate's indexes, admission, cancellation and sparse cache claims.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::{Arc, Mutex};

use collective_fs::draft::directory::Directory;
use collective_fs::draft::link::PublicLink;
use collective_fs::draft::membership::{Error, Output, Receipt, Request, Source, Verified};
use collective_fs::draft::reader::{PageSource, ReadError, Reader};
use collective_object::{Cid, ObjectBounds, ObjectRef, verify_and_decode_envelope};
use collective_runtime::{CancellationToken, DurationNs, Either, select_biased, timeout};

use super::{CONTROL, DRAFT, Usage};

const SLOTS: usize = CONTROL as usize;

struct Slot {
    receipt: Receipt,
    peer: SocketAddr,
    cancel: CancellationToken,
}

struct Entry {
    bytes: Arc<[u8]>,
    touched: u64,
    users: [bool; SLOTS],
    pins: usize,
}

#[derive(Default)]
struct State {
    slots: [Option<Slot>; SLOTS],
    generation: u64,
    joining: bool,
    reads: [Option<(usize, CancellationToken)>; 2],
    objects: BTreeMap<Cid, Entry>,
    limit: usize,
    tick: u64,
    hits: u64,
    evictions: u64,
    bypasses: u64,
}

impl State {
    fn find(&self, alias: &str) -> Option<(usize, &Slot)> {
        self.slots.iter().enumerate().find_map(|(i, slot)| {
            let slot = slot.as_ref()?;
            (slot.receipt.alias == alias && !slot.cancel.is_cancelled()).then_some((i, slot))
        })
    }

    fn lookup(&mut self, cid: &Cid) -> Option<Arc<[u8]>> {
        let entry = self.objects.get(cid)?;
        self.hits += 1;
        Some(entry.bytes.clone())
    }

    fn size(&self) -> usize {
        self.objects.values().map(|entry| entry.bytes.len()).sum()
    }

    fn admit(&mut self, slot: usize, cid: &Cid, bytes: &Arc<[u8]>, pin: bool) -> bool {
        self.tick += 1;
        if !self.objects.contains_key(cid) {
            let mut needed = (self.size() + bytes.len()).saturating_sub(self.limit);
            let mut eligible: Vec<_> = self.objects.iter().filter(|(_, e)| e.pins == 0).collect();
            eligible.sort_by_key(|(_, e)| e.touched);
            let mut victims = Vec::new();
            for (key, entry) in eligible {
                if needed == 0 {
                    break;
                }
                needed = needed.saturating_sub(entry.bytes.len());
                victims.push(key.clone());
            }
            if needed != 0 {
                self.bypasses += u64::from(pin);
                return false;
            }
            for victim in victims {
                self.objects.remove(&victim);
                self.evictions += 1;
            }
        }
        let entry = self.objects.entry(cid.clone()).or_insert_with(|| Entry {
            bytes: bytes.clone(),
            touched: 0,
            users: [false; SLOTS],
            pins: 0,
        });
        entry.touched = self.tick;
        entry.users[slot] = true;
        entry.pins += usize::from(pin);
        true
    }
}

pub(super) struct Slots(Mutex<State>);

struct Reservation<'a>(&'a Slots);

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.0.lock().joining = false;
    }
}

struct Walk<'a> {
    owner: &'a Slots,
    source: &'a dyn Source,
    peer: SocketAddr,
    slot: usize,
    index: usize,
    pins: Vec<Cid>,
}

impl PageSource for Walk<'_> {
    type Bytes = Arc<[u8]>;
    type Error = Error;
    const OFFER_SIBLINGS: bool = false;

    async fn fetch_page(&mut self, cid: &Cid, _: &[Cid]) -> Result<Self::Bytes, ReadError<Error>> {
        let local = self.owner.lock().lookup(cid);
        let raw = match local {
            Some(raw) => raw,
            None => get(self.source, self.peer, cid)
                .await
                .map_err(|source| ReadError::Fetch {
                    cid: cid.clone(),
                    source,
                })?,
        };
        if self.owner.lock().admit(self.slot, cid, &raw, true) {
            self.pins.push(cid.clone());
        }
        Ok(raw)
    }
}

impl Drop for Walk<'_> {
    fn drop(&mut self) {
        let mut state = self.owner.lock();
        for cid in &self.pins {
            state.objects.get_mut(cid).expect("pinned page").pins -= 1;
        }
        let (_, drained) = state.reads[self.index].take().expect("read permit");
        drop(state);
        drained.cancel();
    }
}

async fn get(source: &dyn Source, peer: SocketAddr, cid: &Cid) -> Result<Arc<[u8]>, Error> {
    let raw = timeout(
        source.clock(),
        DurationNs::from_secs(1),
        source.fetch(peer, cid),
    )
    .await
    .map_err(|_| Error::TimedOut)?
    .map_err(|source| Error::Peer {
        cid: cid.clone(),
        source,
    })?;
    verify_and_decode_envelope(cid, &raw, &ObjectBounds::DRAFT_DEFAULT, DRAFT).map_err(|e| {
        Error::Entity {
            cid: cid.clone(),
            source: e.into(),
        }
    })?;
    Ok(raw)
}

impl Slots {
    pub fn new(limit: usize) -> Self {
        Self(Mutex::new(State {
            limit,
            ..State::default()
        }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.lock().expect("slot control poisoned")
    }

    pub fn usage(&self) -> Usage {
        let s = self.lock();
        Usage {
            joined: s.slots.iter().flatten().count(),
            joining: s.joining,
            reads: s.reads.iter().flatten().count(),
            raw: s.size(),
            objects: s.objects.len(),
            pins: s.objects.values().map(|e| e.pins).sum(),
            claims: s
                .objects
                .values()
                .flat_map(|e| e.users)
                .filter(|x| *x)
                .count(),
            hits: s.hits,
            evictions: s.evictions,
            bypasses: s.bypasses,
        }
    }

    pub fn identity(&self, name: &str) -> Option<(Cid, u64)> {
        let s = self.lock();
        let (_, slot) = s.find(name)?;
        Some((slot.receipt.root.clone(), slot.receipt.generation))
    }

    pub fn aliases(&self, prefix: &str) -> Vec<String> {
        let mut names: Vec<_> = self
            .lock()
            .slots
            .iter()
            .flatten()
            .filter(|b| !b.cancel.is_cancelled() && b.receipt.alias.starts_with(prefix))
            .map(|b| b.receipt.alias.clone())
            .collect();
        names.sort();
        names
    }

    pub fn cached(&self, cid: &Cid) -> bool {
        self.lock().objects.contains_key(cid)
    }

    pub fn evict(&self, cid: &Cid) -> Result<bool, Error> {
        let mut s = self.lock();
        if s.objects.get(cid).is_some_and(|e| e.pins != 0) {
            return Err(Error::Busy);
        }
        let removed = s.objects.remove(cid).is_some();
        s.evictions += u64::from(removed);
        Ok(removed)
    }

    pub async fn join(&self, source: &dyn Source, link: &PublicLink) -> Result<Receipt, Error> {
        let root = link.root();
        let (slot, alias, local) = {
            let mut s = self.lock();
            if let Some(b) = s.slots.iter().flatten().find(|b| &b.receipt.root == root) {
                if b.cancel.is_cancelled() {
                    return Err(Error::Busy);
                }
                return Ok(Receipt {
                    already_joined: true,
                    ..b.receipt.clone()
                });
            }
            if s.joining {
                return Err(Error::Busy);
            }
            let slot = s
                .slots
                .iter()
                .position(Option::is_none)
                .ok_or(Error::CatalogFull)?;
            let names: Vec<_> = s
                .slots
                .iter()
                .flatten()
                .map(|b| b.receipt.alias.as_str())
                .collect();
            let alias = link.available_alias(&names);
            s.joining = true;
            (slot, alias, s.lookup(root))
        };
        let _reservation = Reservation(self);
        let raw = match local {
            Some(raw) => raw,
            None => get(source, link.peer(), root).await?,
        };
        Directory::decode(&ObjectRef::public(root.clone()), &raw, DRAFT).map_err(|source| {
            Error::Entity {
                cid: root.clone(),
                source,
            }
        })?;
        let mut s = self.lock();
        if !s.admit(slot, root, &raw, false) {
            return Err(Error::Busy);
        }
        s.generation += 1;
        let receipt = Receipt {
            alias,
            root: root.clone(),
            generation: s.generation,
            already_joined: false,
        };
        s.slots[slot] = Some(Slot {
            receipt: receipt.clone(),
            peer: link.peer(),
            cancel: CancellationToken::new(),
        });
        Ok(receipt)
    }

    pub async fn read(
        &self,
        source: &dyn Source,
        name: &str,
        request: Request<'_>,
    ) -> Result<Verified, Error> {
        let (slot, binding, peer, cancel, index) = {
            let mut s = self.lock();
            let (slot, b) = s.find(name).ok_or(Error::NotJoined)?;
            let index = s
                .reads
                .iter()
                .position(Option::is_none)
                .ok_or(Error::Busy)?;
            let selected = (slot, b.receipt.clone(), b.peer, b.cancel.clone(), index);
            s.reads[index] = Some((slot, CancellationToken::new()));
            selected
        };
        let walk = Walk {
            owner: self,
            source,
            peer,
            slot,
            index,
            pins: Vec::new(),
        };
        let work = async {
            let mut reader =
                Reader::from_page_source(ObjectRef::public(binding.root.clone()), DRAFT, walk)
                    .expect("explicit draft permission");
            let (path, result) = match request {
                Request::Open(path) => (path, reader.read_file(path).await.map(Output::File)),
                Request::List(path) => (path, reader.list(path).await.map(Output::Directory)),
            };
            let output = result.map_err(|e| match e {
                ReadError::NameAbsent { directory, name } => Error::NameAbsent { directory, name },
                ReadError::Fetch { source, .. } => source,
                ReadError::Entity { cid, source } => Error::Entity { cid, source },
                ReadError::WrongKind {
                    cid,
                    expected,
                    declared,
                } => Error::WrongKind {
                    cid,
                    expected,
                    declared,
                },
                ReadError::InvalidPath(_) | ReadError::InvalidRange { .. } => Error::InvalidPath,
            })?;
            Ok(Verified {
                root: binding.root,
                generation: binding.generation,
                path: path.into(),
                output,
            })
        };
        let deadline = match request {
            Request::List(_) => DurationNs::from_millis(1750),
            Request::Open(_) => DurationNs::from_secs(360),
        };
        let walk = timeout(source.clock(), deadline, work);
        match select_biased(cancel.cancelled(), pin!(walk)).await {
            Either::First(()) => Err(Error::Cancelled),
            Either::Second(result) => result.map_err(|_| Error::TimedOut)?,
        }
    }

    pub async fn leave(&self, name: &str) -> Result<(), Error> {
        let (slot, cancel, drains) = {
            let s = self.lock();
            let (slot, b) = s.find(name).ok_or(Error::NotJoined)?;
            let drains: Vec<_> = s
                .reads
                .iter()
                .flatten()
                .filter(|r| r.0 == slot)
                .map(|r| r.1.clone())
                .collect();
            (slot, b.cancel.clone(), drains)
        };
        cancel.cancel();
        for drain in drains {
            drain.cancelled().await;
        }
        let mut s = self.lock();
        s.objects.retain(|_, e| {
            e.users[slot] = false;
            e.users.contains(&true)
        });
        s.slots[slot] = None;
        Ok(())
    }
}
