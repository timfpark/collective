//! A selection costs no running reader. A permit covers the walk and the
//! handoff; only the walk holds raw objects against eviction.

use std::future::ready;
use std::net::SocketAddr;
use std::pin::pin;
use std::sync::Arc;

use collective_object::{
    Cid, FormatPolicy, ObjectBounds, ObjectError, ObjectRef, verify_and_decode_envelope,
};
use collective_runtime::{
    BoxFuture, CancellationToken, Clock, DurationNs, Either, select_biased, timeout,
};

use super::{Active, Catalog, Error, Id, Name, READ_BYTES, Route, State};
use crate::draft::directory::Directory;
use crate::draft::path_components;
use crate::draft::reader::{PageSource, ReadError, Reader};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    DirectLoopback,
    TorOnly,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PeerError {
    Unreachable,
    NotHeld,
    TimedOut,
    Failed,
}

/// Driver boundary for one operation. Report the effective caller/owner
/// policy. Map the checked socket to exactly one simulated source or use
/// that numeric loopback endpoint. No discovery, retries or extra cache.
/// Bound the reply to the draft raw-object limit and cancel on future drop.
pub trait Source: Sync {
    fn policy(&self) -> Policy;
    fn clock(&self) -> &dyn Clock;
    fn fetch<'a>(
        &'a self,
        peer: SocketAddr,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<Arc<[u8]>, PeerError>>;
}

impl Route {
    pub(super) fn checked(source: &dyn Source, peer: SocketAddr) -> Result<Self, Error> {
        let policy = source.policy();
        if policy != Policy::DirectLoopback {
            return Err(Error::Policy);
        }
        Ok(Self { peer, policy })
    }
}

#[derive(Clone, Copy)]
pub enum Request<'a> {
    /// The empty path lists the root. Listing verifies no listed children.
    List(&'a str),
    Open(&'a str),
}

impl<'a> Request<'a> {
    fn path(self) -> &'a str {
        match self {
            Self::List(path) | Self::Open(path) => path,
        }
    }
}

pub enum Output {
    Directory(Directory),
    File(Vec<u8>),
}

pub struct Verified {
    pub root: Cid,
    pub generation: u64,
    pub path: String,
    pub output: Output,
}

pub struct Selection<'a> {
    owner: &'a Catalog,
    source: &'a dyn Source,
    id: Id,
    root: Cid,
    route: Route,
    request: Request<'a>,
}

struct Contact<'a>(&'a Catalog);

impl Drop for Contact<'_> {
    fn drop(&mut self) {
        self.0.lock().in_flight -= 1;
    }
}

impl Catalog {
    /// Check the entire relative path before lookup. A renamed selection
    /// still reads the same root. A departed generation can never dispatch.
    pub fn select<'a>(
        &'a self,
        source: &'a dyn Source,
        alias: &str,
        request: Request<'a>,
    ) -> Result<Selection<'a>, Error> {
        if source.policy() != Policy::DirectLoopback {
            return Err(Error::Policy);
        }
        Name::parse(alias)?;
        if !matches!(request, Request::List("")) && path_components(request.path()).is_err() {
            return Err(Error::InvalidPath);
        }
        let mut state = self.lock();
        let slot = state.members.find(alias).ok_or(Error::NotJoined)?;
        let row = &state.members.rows[slot];
        Ok(Selection {
            owner: self,
            source,
            id: Id {
                slot,
                generation: row.generation,
            },
            root: row.root.clone(),
            route: row.route,
            request,
        })
    }

    pub(super) async fn fetch(
        &self,
        source: &dyn Source,
        route: Route,
        id: Option<Id>,
        cid: &Cid,
    ) -> Result<Arc<[u8]>, Error> {
        if source.policy() != route.policy {
            return Err(Error::Policy);
        }
        {
            let mut state = self.lock();
            if id.is_some_and(|id| !state.members.active(id)) {
                return Err(Error::Cancelled);
            }
            state.requests += 1;
            state.in_flight += 1;
        }
        let _contact = Contact(self);
        let reply = timeout(
            source.clock(),
            DurationNs::from_secs(1),
            source.fetch(route.peer, cid),
        )
        .await
        .map_err(|_| Error::TimedOut)?;
        let mut state = self.lock();
        if let Ok(raw) = &reply {
            state.received += raw.len() as u64;
        }
        if id.is_some_and(|id| !state.members.active(id)) {
            return Err(Error::Cancelled);
        }
        reply.map_err(|source| Error::Peer {
            cid: cid.clone(),
            source,
        })
    }
}

struct Permit<'a> {
    owner: &'a Catalog,
    index: usize,
    cancel: CancellationToken,
}

struct Walk<'a> {
    selection: &'a Selection<'a>,
    read: usize,
}

impl PageSource for Walk<'_> {
    type Bytes = Arc<[u8]>;
    type Error = Error;
    const OFFER_SIBLINGS: bool = false;

    async fn fetch_page(&mut self, cid: &Cid, _: &[Cid]) -> Result<Self::Bytes, ReadError<Error>> {
        self.selection
            .object(self.read, cid)
            .await
            .map_err(|source| ReadError::Fetch {
                cid: cid.clone(),
                source,
            })
    }
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut state = self.owner.lock();
        state.cache.unpin(self.index);
        let read = state.reads[self.index].take().expect("live permit");
        if !state.members.active(read.id)
            && !state
                .reads
                .iter()
                .flatten()
                .any(|other| other.id == read.id)
        {
            state.retire(read.id);
        }
        drop(state);
        read.drained.cancel();
    }
}

impl Selection<'_> {
    fn acquire(&self) -> Result<Permit<'_>, Error> {
        if self.source.policy() != self.route.policy {
            return Err(Error::Policy);
        }
        let mut state = self.owner.lock();
        self.check(&state)?;
        let index = state
            .reads
            .iter()
            .position(Option::is_none)
            .ok_or(Error::Busy)?;
        state.check_work(READ_BYTES)?;
        let cancel = CancellationToken::new();
        state.reads[index] = Some(Active {
            id: self.id,
            cancel: cancel.clone(),
            drained: CancellationToken::new(),
        });
        Ok(Permit {
            owner: self.owner,
            index,
            cancel,
        })
    }

    fn check(&self, state: &State) -> Result<(), Error> {
        if !state.members.active(self.id) {
            return Err(Error::Cancelled);
        }
        Ok(())
    }

    async fn object(&self, read: usize, cid: &Cid) -> Result<Arc<[u8]>, Error> {
        let invalid = |error: ObjectError| Error::Entity {
            cid: cid.clone(),
            source: error.into(),
        };
        cid.check_verifiable(DRAFT).map_err(invalid)?;
        {
            let mut state = self.owner.lock();
            self.check(&state)?;
            let State {
                cache,
                members,
                limits,
                ..
            } = &mut *state;
            if let Some(raw) = cache.lookup(cid) {
                cache.hold(&mut members.rows, self.id, read, cid, &raw, *limits)?;
                return Ok(raw);
            }
        }
        let raw = self
            .owner
            .fetch(self.source, self.route, Some(self.id), cid)
            .await?;
        // Match the preview host's admission boundary. The path reader then
        // verifies the exact bytes and entity in context, including on hits.
        verify_and_decode_envelope(cid, &raw, &ObjectBounds::DRAFT_DEFAULT, DRAFT)
            .map_err(invalid)?;
        let mut state = self.owner.lock();
        self.check(&state)?;
        let State {
            cache,
            members,
            limits,
            ..
        } = &mut *state;
        cache.hold(&mut members.rows, self.id, read, cid, &raw, *limits)?;
        Ok(raw)
    }

    async fn walk(&self, read: usize) -> Result<Output, Error> {
        let mut reader = Reader::from_page_source(
            ObjectRef::public(self.root.clone()),
            DRAFT,
            Walk {
                selection: self,
                read,
            },
        )
        .expect("draft reader with explicit draft permission");
        match self.request {
            Request::List(path) => reader.list(path).await.map(Output::Directory),
            Request::Open(path) => reader.read_file(path).await.map(Output::File),
        }
        .map_err(|error| match error {
            ReadError::Fetch { source, .. } => source,
            ReadError::Entity { cid, source } => Error::Entity { cid, source },
            ReadError::InvalidPath(_) | ReadError::InvalidRange { .. } => Error::InvalidPath,
            ReadError::NameAbsent { directory, name } => Error::NameAbsent { directory, name },
            ReadError::WrongKind {
                cid,
                expected,
                declared,
            } => Error::WrongKind {
                cid,
                expected,
                declared,
            },
        })
    }

    pub async fn run(self) -> Result<Verified, Error> {
        self.deliver(ready).await
    }

    /// Keep one of the owner's two permits until the driver has handed off
    /// the complete result. On cancellation drop a stalled delivery just as
    /// we drop a stalled fetch. Never re-resolve the alias after a wait.
    pub async fn deliver<T, F: Future<Output = T>>(
        self,
        send: impl FnOnce(Verified) -> F,
    ) -> Result<T, Error> {
        let permit = self.acquire()?;
        let (walk, delivery) = match self.request {
            Request::List(_) => (DurationNs::from_millis(1750), DurationNs::from_secs(2)),
            Request::Open(_) => (DurationNs::from_secs(360), DurationNs::from_secs(15)),
        };
        let work = async {
            let clock = self.source.clock();
            let output = timeout(clock, walk, self.walk(permit.index))
                .await
                .map_err(|_| Error::TimedOut)??;
            {
                let mut state = self.owner.lock();
                self.check(&state)?;
                state.cache.unpin(permit.index);
            }
            let result = Verified {
                root: self.root.clone(),
                generation: self.id.generation,
                path: self.request.path().to_owned(),
                output,
            };
            let sent = timeout(clock, delivery, send(result))
                .await
                .map_err(|_| Error::TimedOut)?;
            self.check(&self.owner.lock())?;
            Ok(sent)
        };
        match select_biased(permit.cancel.cancelled(), pin!(work)).await {
            Either::First(()) => Err(Error::Cancelled),
            Either::Second(result) => result,
        }
    }
}
