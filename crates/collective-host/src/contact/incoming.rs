//! Independently authorized introduction requests, not a peer listener.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::{Arc, Mutex};

use collective_runtime::{DurationNs, InstantNs, select_biased};
use collective_transport::{ClientRole, ContactScope, PeerContext, PeerId, TransportError};

use super::{Action, Admission, Contact, ContactBounds, Context, Pool, Referrals, Restrictions};
use crate::Host;

/// The discovery experiment supplies session results separately from the
/// membership decision. A discovery double cannot construct a verified
/// `PeerContext` or authorize any collection traffic.
pub trait IncomingSession: Sync {
    fn context(&self) -> &PeerContext;

    /// The proven caller on this channel, or `None` for an anonymous
    /// public introduction. Never infer this from a source or header.
    fn caller(&self, pool: Pool, server: &PeerId) -> Result<Option<&PeerId>, TransportError>;
}

impl IncomingSession for PeerContext {
    fn context(&self) -> &PeerContext {
        self
    }

    fn caller(&self, pool: Pool, server: &PeerId) -> Result<Option<&PeerId>, TransportError> {
        self.check()?;
        if let Some(session) = self.session() {
            let scope = match pool {
                Pool::Public => ContactScope::PublicDirect,
                Pool::TorOnly => ContactScope::PublicTorOnly,
                Pool::Private(n) => ContactScope::Private(n),
            };
            if session.server().scope != scope
                || &session.server().peer_id != server
                || session.client_role() != ClientRole::Reader
            {
                return Err(TransportError::Rejected);
            }
        }
        Ok(self.peer_id())
    }
}

/// One active request per authenticated source. Anonymous callers share one
/// bucket, with a reserved public slot and request in each window.
#[derive(Clone, Copy, Debug)]
pub struct IncomingLimits {
    pub bounds: ContactBounds,
    pub max_request_bytes: usize,
    pub max_reply_bytes: usize,
    pub timeout: DurationNs,
    pub window: DurationNs,
    pub max_requests: usize,
    pub max_per_source: usize,
    pub max_concurrent: usize,
}

pub struct Introducer {
    ctx: Context,
    limits: IncomingLimits,
    usage: Mutex<Usage>,
}

#[derive(Default)]
struct Usage {
    start: InstantNs,
    requests: usize,
    counts: BTreeMap<Option<PeerId>, usize>,
    active: BTreeSet<Option<PeerId>>,
}

struct Slot<'a> {
    owner: &'a Introducer,
    source: Option<PeerId>,
}

impl Drop for Slot<'_> {
    fn drop(&mut self) {
        self.owner
            .usage
            .lock()
            .expect("introduction usage poisoned")
            .active
            .remove(&self.source);
    }
}

impl Host {
    /// Opt into answering introductions. This creates no network service
    /// and grants no other role, including serving objects.
    pub fn introducer(
        &self,
        restrictions: Restrictions,
        limits: IncomingLimits,
        admission: Arc<dyn Admission>,
    ) -> Result<Introducer, TransportError> {
        if limits.window.is_zero() {
            return Err(TransportError::Rejected);
        }
        Ok(Introducer {
            ctx: Context::new(self, restrictions, limits.bounds, admission)?,
            limits,
            usage: Mutex::default(),
        })
    }
}

impl Introducer {
    /// Stop this role only, including any outstanding volunteer lookups.
    pub fn withdraw(&self) {
        self.ctx.withdrawn.cancel();
    }

    fn reserve(&self, source: Option<PeerId>) -> Result<Slot<'_>, TransportError> {
        let now = self.ctx.clock.now();
        let mut usage = self.usage.lock().expect("introduction usage poisoned");
        if now.saturating_duration_since(usage.start) >= self.limits.window {
            usage.start = now;
            usage.requests = 0;
            usage.counts.clear();
        }
        let reserve = source.is_some() && !matches!(self.ctx.pool, Pool::Private(_));
        let requests = usage
            .requests
            .saturating_add(usize::from(reserve && !usage.counts.contains_key(&None)));
        let active = usage.active.len() + usize::from(reserve && !usage.active.contains(&None));
        if requests >= self.limits.max_requests
            || active >= self.limits.max_concurrent
            || usage.counts.get(&source).copied().unwrap_or(0) >= self.limits.max_per_source
            || !usage.active.insert(source.clone())
        {
            return Err(TransportError::Overloaded);
        }
        usage.requests += 1;
        *usage.counts.entry(source.clone()).or_default() += 1;
        Ok(Slot {
            owner: self,
            source,
        })
    }

    /// Answer on an already checked channel. `pool` and `caller` come from
    /// that session, never request fields. `sample` supplies at most the
    /// requested number of recently verified volunteers, not connected peers.
    /// Only start that work after admission and charging the incoming request.
    pub async fn reply<'a, F>(
        &self,
        pool: Pool,
        session: &dyn IncomingSession,
        request_bytes: usize,
        sample: impl FnOnce(usize) -> F,
    ) -> Result<Vec<Contact>, TransportError>
    where
        F: Future<Output = Result<&'a [Contact], TransportError>>,
    {
        let clock = &self.ctx.clock;
        let deadline = clock.now().saturating_add(self.limits.timeout);
        let caller = session.context();
        if self.ctx.withdrawn.is_cancelled() || caller.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        let peer = session.caller(pool, &self.ctx.local)?;
        if pool != self.ctx.pool
            || !self.ctx.routes.allows(caller.transport())
            || peer == Some(&self.ctx.local)
            || (matches!(pool, Pool::Private(_)) && peer.is_none())
            || request_bytes > self.limits.max_request_bytes
        {
            return Err(TransportError::Rejected);
        }
        let action = Action::IntroduceTo(peer);
        let grant = self.ctx.permit(action).ok_or(TransportError::Rejected)?;
        let _slot = self.reserve(peer.cloned())?;
        let count = self.limits.bounds.max_referrals;
        let volunteers = select_biased! {
            _ = self.ctx.withdrawn.cancelled() => Err(TransportError::Cancelled),
            _ = caller.cancel().cancelled() => Err(TransportError::Cancelled),
            _ = grant.revoked.cancelled() => Err(TransportError::Rejected),
            _ = clock.sleep_until(grant.until) => Err(TransportError::Rejected),
            _ = clock.sleep_until(deadline) => Err(TransportError::TimedOut),
            result = async {
                match caller.session() {
                    Some(s) => s.for_call()?.guard(sample(count)).await,
                    None => sample(count).await,
                }
            } => result,
        }?;
        let mut reply = Referrals::new(count, self.limits.max_reply_bytes, self.ctx.bounds);
        let mut peers = BTreeSet::new();
        let mut endpoints = BTreeSet::new();
        for contact in volunteers.iter().take(count) {
            if peer != Some(&contact.peer)
                && self.ctx.check(contact, true).is_ok()
                && contact.control_bytes() <= reply.remaining_bytes()
                && peers.insert(&contact.peer)
                && endpoints.insert(&contact.endpoint)
            {
                reply.push(contact.clone())?;
            }
        }
        if self.ctx.withdrawn.is_cancelled() || caller.is_cancelled() {
            return Err(TransportError::Cancelled);
        }
        if session.caller(pool, &self.ctx.local)? != peer
            || !grant.current(clock.now())
            || self.ctx.permit(action).is_none()
        {
            return Err(TransportError::Rejected);
        }
        if clock.now() >= deadline {
            return Err(TransportError::TimedOut);
        }
        Ok(reply.contacts)
    }
}
