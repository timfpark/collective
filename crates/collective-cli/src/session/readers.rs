//! The foreground owner runs all exchanges on one thread. Borrow the slot
//! table only for synchronous decisions; never hold it across a peer call,
//! client confirmation or drain.

use std::cell::RefCell;
use std::io::{self, Write};
use std::path::Path;
use std::rc::{Rc, Weak};
use std::sync::Arc;

use collective_runtime::CancellationToken;
use tokio::sync::{Mutex, MutexGuard, RwLock, Semaphore};

use super::cache::Cache;
use super::reader::{Joined, Source};
use super::status::{ReaderStatus, Reading};
use super::{
    Action, Confirmation, Error, Handlers, Host, Owner, PublicLink, Rejection, Reply, Response,
    Role, Sessions, Status, engine, reader, status, tor_only,
};
use crate::control::Delivery;

pub(super) const SLOTS: usize = 8;
pub(super) const READS: usize = 2;

pub(super) struct Readers {
    slots: RefCell<[Option<Rc<Binding>>; SLOTS]>,
    joining: Mutex<()>,
    reads: Arc<Semaphore>,
    cache: Cache,
}

struct Binding {
    host: Host,
    reader: Joined,
    cancel: Mutex<CancellationToken>,
    drain: Arc<RwLock<()>>,
}

impl Binding {
    fn closing(&self) -> bool {
        self.cancel.try_lock().is_err()
    }
}

/// Follow this binding, not its alias or slot. A cancelled drain can reopen
/// the same binding with a fresh read token; a replacement never inherits it.
pub(super) struct Watch(Weak<Binding>);

impl Watch {
    pub(super) async fn active(&self) -> Option<CancellationToken> {
        let binding = self.0.upgrade()?;
        let cancel = binding.cancel.lock().await;
        (!binding.host.tasks().is_closed()).then(|| cancel.clone())
    }
}

struct Proposal<'a> {
    receipt: Vec<u8>,
    change: Change<'a>,
}

enum Change<'a> {
    Existing(Weak<Binding>),
    Add {
        _reservation: MutexGuard<'a, ()>,
        slot: usize,
        binding: Rc<Binding>,
        raw: Arc<[u8]>,
        transferred: u64,
    },
}

impl Readers {
    pub(super) fn new(cache_bytes: u64) -> Self {
        Self {
            slots: RefCell::default(),
            joining: Mutex::new(()),
            reads: Arc::new(Semaphore::new(READS)),
            cache: Cache::new(cache_bytes),
        }
    }

    fn find(&self, alias: &str) -> Option<(usize, Rc<Binding>, CancellationToken)> {
        self.slots
            .borrow()
            .iter()
            .enumerate()
            .find_map(|(i, slot)| {
                let binding = slot.as_ref().filter(|b| b.reader.alias == alias)?;
                let cancel = binding.cancel.try_lock().ok()?.clone();
                Some((i, binding.clone(), cancel))
            })
    }

    fn last_active(&self) -> bool {
        self.slots
            .borrow()
            .iter()
            .flatten()
            .filter(|binding| !binding.closing())
            .count()
            == 1
    }

    pub(super) fn watch(&self, alias: &str) -> Reply<Watch> {
        let (_, binding, _) = self.find(alias).ok_or(Rejection::NotJoined)?;
        Ok(Watch(Rc::downgrade(&binding)))
    }

    pub(super) fn single_reader(&self) -> Option<Joined> {
        let slots = self.slots.borrow();
        let mut active = slots.iter().flatten().filter(|b| !b.closing());
        let first = active.next()?;
        active.next().is_none().then(|| first.reader.clone())
    }

    pub(super) async fn status(&self) -> ReaderStatus {
        let usage = self.cache.usage().await;
        let mut status = ReaderStatus {
            joining: self.joining.try_lock().is_err(),
            total: usage.total,
            ..ReaderStatus::default()
        };
        for (id, slot) in self.slots.borrow().iter().enumerate() {
            let Some(binding) = slot else { continue };
            if binding.closing() {
                status.leaving += 1;
            } else {
                status.joined.push(Reading {
                    alias: binding.reader.alias.clone(),
                    root: binding.reader.root.clone(),
                    used: usage.readers[id],
                });
            }
        }
        status.joined.sort_by(|a, b| a.alias.cmp(&b.alias));
        status
    }

    async fn prepare(
        &self,
        link: &PublicLink,
        parent: Option<&Host>,
        handlers: &impl Handlers,
    ) -> Reply<Proposal<'_>> {
        if tor_only() {
            return Err(Rejection::TorOnly);
        }
        let (reservation, slot) = {
            let slots = self.slots.borrow();
            for binding in slots.iter().flatten() {
                if &binding.reader.root == link.root() {
                    if binding.closing() {
                        return Err(Rejection::Busy);
                    }
                    return Ok(Proposal {
                        receipt: binding.reader.receipt(true),
                        change: Change::Existing(Rc::downgrade(binding)),
                    });
                }
            }
            let reservation = self.joining.try_lock().map_err(|_| Rejection::Busy)?;
            let slot = slots
                .iter()
                .position(Option::is_none)
                .ok_or(Rejection::ReaderLimit)?;
            (reservation, slot)
        };
        let host = engine(parent, Some(link), Some(&self.cache))?;
        let root = handlers.verify_root(&host, link.root()).await?;
        // The reservation serializes allocation through COMMIT. Closing
        // bindings still occupy both their slot and their displayed name.
        let slots = self.slots.borrow();
        let occupied: Vec<_> = slots
            .iter()
            .flatten()
            .map(|b| b.reader.alias.as_str())
            .collect();
        let reader = Joined {
            alias: link.available_alias(&occupied),
            root: link.root().clone(),
            first_file: root.first_file,
        };
        Ok(Proposal {
            receipt: reader.receipt(false),
            change: Change::Add {
                _reservation: reservation,
                slot,
                binding: Rc::new(Binding {
                    host,
                    reader,
                    cancel: Mutex::default(),
                    drain: Arc::default(),
                }),
                raw: root.raw,
                transferred: root.transferred,
            },
        })
    }

    async fn commit(&self, change: Change<'_>) -> Reply<Option<u64>> {
        match change {
            Change::Existing(binding) => {
                if binding.upgrade().is_some_and(|b| !b.closing()) {
                    Ok(None)
                } else {
                    Err(Rejection::NotJoined)
                }
            }
            Change::Add {
                _reservation,
                slot,
                binding,
                raw,
                transferred,
            } => {
                self.cache
                    .admit(slot, &binding.reader.root, raw)
                    .await?
                    .ok_or(Rejection::Busy)?;
                self.slots.borrow_mut()[slot] = Some(binding);
                Ok(Some(transferred))
            }
        }
    }

    async fn leave(&self, slot: usize, binding: &Binding) -> Reply<()> {
        // Holding the gate hides this binding and prevents new admissions.
        // If the control deadline interrupts the drain, the gate reopens on
        // the same binding with a fresh token, not a permanently stuck slot.
        let mut gate = binding
            .cancel
            .try_lock()
            .map_err(|_| Rejection::NotJoined)?;
        std::mem::take(&mut *gate).cancel();
        let _drained = binding.drain.write().await;
        self.cache.release(slot).await?;
        binding.host.shutdown();
        binding.host.wait_idle().await;
        self.slots.borrow_mut()[slot] = None;
        Ok(())
    }

    pub(super) async fn shutdown(self) -> usize {
        let mut count = 0;
        for binding in self.slots.into_inner().into_iter().flatten() {
            binding.host.shutdown();
            binding.host.wait_idle().await;
            count += 1;
        }
        count
    }
}

impl<F: Handlers> Sessions<F> {
    pub(super) async fn join(
        &self,
        input: &[u8],
        confirm: Option<Confirmation<'_>>,
    ) -> io::Result<Reply> {
        let work = async {
            let link = reader::parse_link(input)?;
            self.readers
                .prepare(&link, self.foreground.as_ref(), &self.handlers)
                .await
        };
        let proposed = match confirm {
            Some(confirm) => confirm.propose(work, |p| &p.receipt).await?,
            None => work.await,
        };
        let proposal = match proposed {
            Ok(proposal) => proposal,
            Err(reason) => return Ok(Err(reason)),
        };
        self.accept_join(proposal).await
    }

    pub(super) async fn prompt_join(
        &self,
        root: &Path,
        input: &str,
        at_root: bool,
        verbose: bool,
    ) -> Result<(), Error> {
        let link = reader::parse_link(input.as_bytes())?;
        let proposal = self.readers.prepare(&link, None, &self.handlers).await?;
        let status = Status::for_reader(root, self).await?;
        let receipt = self.accept_join(proposal).await??;
        let prompt = reader::Prompt {
            share: status.shares.activity(),
            at_root,
        };
        reader::report(&link, &receipt, Some(prompt), verbose)
    }

    async fn accept_join(&self, proposal: Proposal<'_>) -> io::Result<Reply> {
        match self.readers.commit(proposal.change).await {
            Err(reason) => return Ok(Err(reason)),
            Ok(Some(bytes)) if self.owner == Owner::Host => {
                writeln!(io::stderr(), "Reader joined: root verified")?;
                if self.verbose {
                    writeln!(io::stderr(), "Transferred: {bytes} B")?;
                }
            }
            Ok(_) => {}
        }
        let mut receipt = vec![self.shares.activity() as u8];
        receipt.extend(proposal.receipt);
        Ok(Ok(receipt))
    }

    pub(super) async fn dispatch(&self, action: &Action) -> io::Result<Response> {
        if action.needs_network() && tor_only() {
            return Ok(Response::Reply(Err(Rejection::TorOnly)));
        }
        let Some((slot, binding, cancel)) = self.readers.find(action.alias()) else {
            return Ok(Response::Reply(Err(Rejection::NotJoined)));
        };
        if matches!(action, Action::Leave(_)) {
            if self.owner == Owner::Standalone(Role::Reader) && self.readers.last_active() {
                // Owner shutdown drops every exchange (including a pending
                // addition) and releases the control socket before the ack.
                return Ok(Response::Stop(Ok(Vec::new())));
            }
            if let Err(reason) = self.readers.leave(slot, &binding).await {
                return Ok(Response::Reply(Err(reason)));
            }
            let share = self.shares.activity();
            if self.owner == Owner::Host {
                writeln!(io::stderr(), "Reader left | {}", status::sharing(share))?;
            }
            return Ok(Response::Reply(Ok(vec![share as u8])));
        }
        let Ok(permit) = self.readers.reads.clone().try_acquire_owned() else {
            return Ok(Response::Reply(Err(Rejection::Busy)));
        };
        let active = binding
            .drain
            .clone()
            .try_read_owned()
            .expect("active reader is not draining");
        let mut source = Source::new(&binding.host, Some((&self.readers.cache, slot)));
        let mut response = tokio::select! {
            biased;
            () = cancel.cancelled() => return Ok(Response::Reply(Err(Rejection::NotJoined))),
            response = self.handlers.read(&mut source, &binding.reader, action) => response,
        };
        let delivery = Some(Delivery {
            _permit: permit,
            _active: active,
            cancel,
        });
        match &mut response {
            Response::File(read) => read.delivery = delivery,
            Response::Listing(Ok(listing)) => listing.delivery = delivery,
            _ => {}
        }
        Ok(response)
    }
}
