//! The foreground owner runs all exchanges on one thread. Borrow the slot
//! table only for synchronous decisions; never hold it across a peer call,
//! client confirmation or drain.

#[cfg(feature = "membership-trial")]
pub(crate) mod trial;

use std::cell::RefCell;
use std::io::{self, Write};
use std::path::Path;
use std::rc::{Rc, Weak};
use std::sync::Arc;

use collective_object::Cid;
use collective_runtime::CancellationToken;
use tokio::sync::{Mutex, RwLock, Semaphore, watch};

use super::cache::Cache;
use super::reader::{Joined, Source};
use super::status::{ReaderStatus, Reading};
use super::{
    Action, Confirmation, Error, Handlers, Host, Join, Owner, Rejection, Reply, Response, Role,
    Sessions, Status, engine, reader, status, tor_only,
};
use crate::control::Delivery;

pub(super) const SLOTS: usize = 8;
pub(super) const READS: usize = 2;

pub(super) struct Readers {
    slots: RefCell<[Option<Rc<Binding>>; SLOTS]>,
    joining: RefCell<Option<String>>,
    reads: Arc<Semaphore>,
    cache: Cache,
}

struct Binding {
    host: Host,
    reader: Joined,
    alias: watch::Sender<String>,
    cancel: Mutex<CancellationToken>,
    drain: Arc<RwLock<()>>,
}

impl Binding {
    fn closing(&self) -> bool {
        self.cancel.try_lock().is_err()
    }

    fn watch(self: &Rc<Self>) -> Watch {
        Watch {
            binding: Rc::downgrade(self),
            alias: self.alias.subscribe(),
        }
    }
}

pub(super) struct Selected<'a> {
    action: &'a Action,
    slot: usize,
    binding: Rc<Binding>,
    cancel: CancellationToken,
}

impl Selected<'_> {
    pub(super) fn watch(&self) -> Watch {
        self.binding.watch()
    }
}

/// Follow this binding, not its alias or slot. A cancelled drain can reopen
/// the same binding with a fresh read token; a replacement never inherits it.
pub(super) struct Watch {
    binding: Weak<Binding>,
    pub(super) alias: watch::Receiver<String>,
}

impl Watch {
    pub(super) async fn active(&self) -> Option<CancellationToken> {
        let binding = self.binding.upgrade()?;
        let cancel = binding.cancel.lock().await;
        (!binding.host.tasks().is_closed()).then(|| cancel.clone())
    }
}

struct Proposal<'a> {
    receipt: Vec<u8>,
    change: Change<'a>,
}

/// Reserve one name through verification and COMMIT, including cancellation
/// paths. Other active readers can still be renamed while the peer is slow.
struct Reservation<'a>(&'a RefCell<Option<String>>);

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        self.0.take();
    }
}

enum Change<'a> {
    Existing(Watch),
    Add {
        _reservation: Reservation<'a>,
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
            joining: RefCell::default(),
            reads: Arc::new(Semaphore::new(READS)),
            cache: Cache::new(cache_bytes),
        }
    }

    pub(super) fn select<'a>(&self, action: &'a Action) -> Reply<Selected<'a>> {
        if action.needs_network() && tor_only() {
            return Err(Rejection::TorOnly);
        }
        let alias = action.alias();
        self.slots
            .borrow()
            .iter()
            .enumerate()
            .find_map(|(slot, entry)| {
                let binding = entry.as_ref().filter(|b| *b.alias.borrow() == alias)?;
                let cancel = binding.cancel.try_lock().ok()?.clone();
                Some(Selected {
                    action,
                    slot,
                    binding: binding.clone(),
                    cancel,
                })
            })
            .ok_or(Rejection::NotJoined)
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

    pub(super) fn single_reader(&self) -> Option<(String, Option<String>)> {
        let slots = self.slots.borrow();
        let mut active = slots.iter().flatten().filter(|b| !b.closing());
        let first = active.next()?;
        active.next().is_none().then(|| {
            (
                first.alias.borrow().clone(),
                first.reader.first_file.clone(),
            )
        })
    }

    pub(super) async fn status(&self) -> ReaderStatus {
        let usage = self.cache.usage().await;
        let mut status = ReaderStatus {
            joining: self.joining.borrow().is_some(),
            total: usage.total,
            ..ReaderStatus::default()
        };
        for (id, slot) in self.slots.borrow().iter().enumerate() {
            let Some(binding) = slot else { continue };
            if binding.closing() {
                status.leaving += 1;
            } else {
                status.joined.push(Reading {
                    alias: binding.alias.borrow().clone(),
                    root: binding.reader.root.clone(),
                    used: usage.readers[id],
                });
            }
        }
        status.joined.sort_by(|a, b| a.alias.cmp(&b.alias));
        status
    }

    // A closing reader still owns its spelling until the drain completes.
    fn check_alias(&self, name: &str, root: &Cid) -> Reply<()> {
        if self.slots.borrow().iter().flatten().any(|other| {
            &other.reader.root != root && other.alias.borrow().eq_ignore_ascii_case(name)
        }) {
            return Err(Rejection::AliasTaken);
        }
        Ok(())
    }

    fn rename(&self, binding: &Binding, name: &str) -> Reply {
        if *binding.alias.borrow() != name {
            self.check_alias(name, &binding.reader.root)?;
            if self
                .joining
                .borrow()
                .as_ref()
                .is_some_and(|pending| pending.eq_ignore_ascii_case(name))
            {
                return Err(Rejection::Busy);
            }
            binding.alias.send_replace(name.to_owned());
        }
        Ok(name.as_bytes().to_vec())
    }

    async fn prepare(
        &self,
        join: &Join,
        parent: Option<&Host>,
        handlers: &impl Handlers,
    ) -> Reply<Proposal<'_>> {
        if tor_only() {
            return Err(Rejection::TorOnly);
        }
        let link = &join.link;
        if let Some(name) = &join.requested {
            self.check_alias(name, link.root())?;
        }
        let (slot, alias) = {
            let slots = self.slots.borrow();
            for binding in slots.iter().flatten() {
                if &binding.reader.root == link.root() {
                    if binding.closing() {
                        return Err(Rejection::Busy);
                    }
                    return Ok(Proposal {
                        receipt: binding.reader.receipt(&binding.alias.borrow(), true),
                        change: Change::Existing(binding.watch()),
                    });
                }
            }
            if self.joining.borrow().is_some() {
                return Err(Rejection::Busy);
            }
            let slot = slots
                .iter()
                .position(Option::is_none)
                .ok_or(Rejection::ReaderLimit)?;
            let alias = join.requested.clone().unwrap_or_else(|| {
                let names: Vec<_> = slots.iter().flatten().map(|b| b.alias.borrow()).collect();
                let occupied: Vec<_> = names.iter().map(|name| name.as_str()).collect();
                link.available_alias(&occupied)
            });
            (slot, alias)
        };
        self.joining.replace(Some(alias.clone()));
        let reservation = Reservation(&self.joining);
        let host = engine(parent, Some(link), Some(&self.cache))?;
        let root = handlers.verify_root(&host, link.root()).await?;
        let reader = Joined {
            root: link.root().clone(),
            first_file: root.first_file,
        };
        Ok(Proposal {
            receipt: reader.receipt(&alias, false),
            change: Change::Add {
                _reservation: reservation,
                slot,
                binding: Rc::new(Binding {
                    host,
                    reader,
                    alias: watch::Sender::new(alias),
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
            Change::Existing(watch) => {
                let binding = watch.binding.upgrade().ok_or(Rejection::NotJoined)?;
                if binding.closing() || binding.host.tasks().is_closed() {
                    return Err(Rejection::NotJoined);
                }
                // Never confirm a stale spelling, even if it has been reused.
                if !matches!(watch.alias.has_changed(), Ok(false)) {
                    return Err(Rejection::Busy);
                }
                Ok(None)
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
            let join = Join::decode(input)?;
            self.readers
                .prepare(&join, self.foreground.as_ref(), &self.handlers)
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
        requested: Option<&str>,
        at_root: bool,
        verbose: bool,
    ) -> Result<(), Error> {
        let join = Join::parse(input, requested)?;
        let proposal = self.readers.prepare(&join, None, &self.handlers).await?;
        let status = Status::for_reader(root, self).await?;
        let receipt = self.accept_join(proposal).await??;
        let prompt = reader::Prompt {
            share: status.shares.activity(),
            at_root,
        };
        reader::report(&join, &receipt, Some(prompt), verbose)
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
        match self.readers.select(action) {
            Ok(selected) => self.dispatch_selected(selected).await,
            Err(reason) => Ok(Response::Reply(Err(reason))),
        }
    }

    pub(super) async fn dispatch_selected(&self, selected: Selected<'_>) -> io::Result<Response> {
        let Selected {
            action,
            slot,
            binding,
            cancel,
        } = selected;
        if let Action::Rename { new, .. } = action {
            return Ok(Response::Reply(self.readers.rename(&binding, new)));
        }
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
