//! A search owns its queue and all its futures. Only bounded contact history
//! survives a search; no session or authorization is reusable on return.

mod attempt;

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use collective_runtime::{
    CancellationToken, DeterministicRng, DeterministicRngExt, DurationNs, InstantNs, RngStream,
    select_biased,
};
use collective_transport::{EndpointDescriptor, PeerId, TransportError};

use super::{
    Action, Admission, Contact, ContactBounds, Context, Exclusion, Permission, Pool, Restrictions,
    ScopedSessions,
};
use crate::Host;

use attempt::Attempt;

/// Experiment inputs, not deployment defaults. The host's request timeout
/// and retry settings are additional ceilings, never fresh search budgets.
#[derive(Clone, Copy, Debug)]
pub struct SearchLimits {
    pub bounds: ContactBounds,
    pub timeout: DurationNs,
    pub max_control_bytes: usize,
    /// Fixed nonzero control charge for a session and query, including
    /// failed attempts. Add the size of each received referral separately.
    pub attempt_bytes: usize,
    /// Bounds both the saved table and cumulative intake, including rejects.
    pub max_contacts: usize,
    /// Maximum contacts, table entries and attempts for one original source
    /// and all descendants, regardless of the names they supply.
    pub max_per_source: usize,
    pub max_attempts: usize,
    /// Supplied and saved contacts are at depth zero.
    pub max_depth: usize,
    /// Outstanding jobs, including in-flight attempts and deferred retries.
    pub max_pending: usize,
    pub max_concurrent: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SearchOutcome {
    #[default]
    NoContact,
    AdmissionDenied,
    Cancelled,
    /// At least one eligible session, not a provider, read or successful join.
    VerifiedSession,
}

/// Local reachability evidence only. Recheck admission and live identity
/// before using the logical ID for any further operation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Neighbor {
    pub pool: Pool,
    pub peer: PeerId,
    pub source: u64,
    pub verified_at: InstantNs,
    pub valid_until: InstantNs,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceUsage {
    pub contacts: usize,
    pub accepted: usize,
    pub attempts: usize,
    pub control_bytes: usize,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchReport {
    pub outcome: SearchOutcome,
    pub neighbors: Vec<Neighbor>,
    pub by_source: BTreeMap<u64, SourceUsage>,
    pub contacts: usize,
    pub attempts: usize,
    pub retries: usize,
    pub control_bytes: usize,
    pub denied: usize,
    pub timeouts: usize,
    pub last_error: Option<TransportError>,
    pub deepest_attempt: usize,
    pub peak_pending: usize,
    /// Maximum number of simultaneous attempt slots allocated in a round.
    pub peak_concurrent: usize,
    pub deadline_reached: bool,
    pub elapsed: DurationNs,
}

pub struct ContactPolicy {
    ctx: Context,
    sessions: Arc<dyn ScopedSessions>,
    limits: SearchLimits,
    rng: RngStream,
    request_timeout: DurationNs,
    retries: u32,
    backoff_base: DurationNs,
    backoff_max: DurationNs,
    saved: BTreeMap<PeerId, Saved>,
}

impl Host {
    /// Create an isolated reader policy. Only an explicit `search` can dial.
    pub fn contact_policy(
        &self,
        restrictions: Restrictions,
        limits: SearchLimits,
        admission: Arc<dyn Admission>,
        sessions: Arc<dyn ScopedSessions>,
    ) -> Result<ContactPolicy, TransportError> {
        if limits.attempt_bytes == 0 {
            return Err(TransportError::Rejected);
        }
        Ok(ContactPolicy {
            ctx: Context::new(self, restrictions, limits.bounds, admission)?,
            sessions,
            limits,
            rng: self.rng_source().substream("collective-host:contacts"),
            request_timeout: self.config().request_timeout,
            retries: self.config().max_retries_per_peer,
            backoff_base: self.config().retry_backoff_base,
            backoff_max: self.config().retry_backoff_max,
            saved: BTreeMap::new(),
        })
    }
}

#[derive(Clone)]
struct Hint {
    source: u64,
    contact: Contact,
    referred: bool,
}

struct Saved {
    hint: Hint,
    verified_at: Option<InstantNs>,
    retry_at: InstantNs,
    permission: Permission,
}

struct Verified {
    hint: Hint,
    at: InstantNs,
    permission: Permission,
}

struct Work {
    hint: Hint,
    depth: usize,
    retry: u32,
    ready: InstantNs,
}

#[derive(Default)]
struct Seeds<'a> {
    supplied: &'a [Contact],
    saved: Vec<(Option<InstantNs>, Hint)>,
    taken: usize,
}

#[derive(Default)]
struct Search {
    pending: VecDeque<Work>,
    peers: BTreeSet<PeerId>,
    endpoints: BTreeSet<EndpointDescriptor>,
    verified: Vec<Verified>,
    report: SearchReport,
}

impl ContactPolicy {
    /// Cancel this role permanently, including pending sessions, without
    /// cancelling an introducer, a confirmed share or another pool.
    #[must_use]
    pub fn withdrawal(&self) -> CancellationToken {
        self.ctx.withdrawn.clone()
    }

    /// Ask for up to `goal` neighbors. Group hints by **locally assigned**
    /// source, not by a value in a peer reply. Keep those assignments stable
    /// across searches. A caller cancellation affects this search only.
    pub async fn search(
        &mut self,
        hints: &BTreeMap<u64, Vec<Contact>>,
        goal: usize,
        cancel: &CancellationToken,
    ) -> SearchReport {
        let start = self.ctx.clock.now();
        let deadline = start.saturating_add(self.limits.timeout);
        let cancel = cancel.child_token();
        let mut search = Search::default();
        if self.ctx.withdrawn.is_cancelled() {
            self.saved.clear();
            return search.finish(SearchOutcome::Cancelled);
        }
        if cancel.is_cancelled() {
            return search.finish(SearchOutcome::Cancelled);
        }
        let Some(reader) = self.ctx.permit(Action::Search) else {
            self.saved.clear();
            return search.finish(SearchOutcome::AdmissionDenied);
        };
        self.saved
            .retain(|_, entry| entry.permission.current(start));
        let mut seeds = self.seeds(hints).peekable();
        let limits = self.limits;
        while search.verified.len() < goal
            && search.attempts_left(limits) > 0
            && self.ctx.clock.now() < deadline
            && reader.current(self.ctx.clock.now())
            && !cancel.is_cancelled()
            && !self.ctx.withdrawn.is_cancelled()
        {
            while search.pending.len() < limits.max_pending
                && search.report.contacts < limits.max_contacts
            {
                let Some(hint) = seeds.next() else { break };
                search.offer(self, hint, 0);
            }
            if search.pending.is_empty() || limits.max_concurrent == 0 {
                break;
            }
            let more_seeds = search.report.contacts < limits.max_contacts && seeds.peek().is_some();
            let mut batch = search.batch(self, deadline, more_seeds, goal);
            let round = attempt::Round {
                ctx: &self.ctx,
                sessions: &*self.sessions,
                reader: &reader,
                cancel: &cancel,
                attempt_bytes: limits.attempt_bytes,
            };
            let run = async {
                if batch.is_empty() {
                    if let Some(next) = search.pending.iter().map(|w| w.ready).min() {
                        self.ctx.clock.sleep_until(next.min(deadline)).await;
                    }
                } else {
                    round.run(&mut batch, goal - search.verified.len()).await;
                }
            };
            select_biased! {
                _ = cancel.cancelled() => (),
                _ = self.ctx.withdrawn.cancelled() => (),
                _ = reader.revoked.cancelled() => (),
                _ = self.ctx.clock.sleep_until(reader.until) => (),
                _ = run => (),
            }
            let interrupted = cancel.is_cancelled()
                || self.ctx.withdrawn.is_cancelled()
                || !reader.current(self.ctx.clock.now());
            for mut attempt in batch {
                if interrupted {
                    attempt.result = None;
                }
                search.complete(self, attempt, reader.until, deadline, more_seeds);
            }
        }

        let now = self.ctx.clock.now();
        search.report.elapsed = now.saturating_duration_since(start);
        search.report.deadline_reached = now >= deadline;
        if cancel.is_cancelled() || self.ctx.withdrawn.is_cancelled() {
            if self.ctx.withdrawn.is_cancelled() {
                self.saved.clear();
            }
            return search.finish(SearchOutcome::Cancelled);
        }
        let Some(current) = self
            .ctx
            .permit(Action::Search)
            .filter(|_| reader.current(now))
        else {
            self.saved.clear();
            return search.finish(SearchOutcome::AdmissionDenied);
        };
        search.handoff(&self.ctx, current.until)
    }

    // Iterate inputs lazily: one source cannot fill the queue before the
    // next gets a turn, even if its supplied list is arbitrarily long.
    fn seeds<'a>(
        &mut self,
        hints: &'a BTreeMap<u64, Vec<Contact>>,
    ) -> impl Iterator<Item = Hint> + use<'a> {
        let mut sources = BTreeMap::<u64, Seeds>::new();
        for (&source, contacts) in hints.iter().take(self.limits.max_contacts) {
            sources.entry(source).or_default().supplied = contacts;
        }
        for saved in self.saved.values() {
            sources
                .entry(saved.hint.source)
                .or_default()
                .saved
                .push((saved.verified_at, saved.hint.clone()));
        }
        let mut sources: Vec<_> = sources.into_iter().collect();
        for (_, seeds) in &mut sources {
            seeds.saved.sort_by_key(|(at, _)| *at);
        }
        self.rng.shuffle(&mut sources);
        sources.sort_by_key(|(_, seeds)| Reverse(seeds.saved.last().and_then(|(at, _)| *at)));
        // Reserve the first turn for a newcomer even with a full warm cache.
        if let Some(i) = sources
            .iter()
            .position(|(_, s)| !s.supplied.is_empty() && s.saved.is_empty())
        {
            sources[..=i].rotate_right(1);
        }
        let mut sources = VecDeque::from(sources);
        let cap = self.limits.max_per_source;
        std::iter::from_fn(move || {
            while let Some((source, mut seeds)) = sources.pop_front() {
                if seeds.taken >= cap {
                    continue;
                }
                let hint = if let Some((first, rest)) = seeds.supplied.split_first() {
                    seeds.supplied = rest;
                    Hint {
                        source,
                        contact: first.clone(),
                        referred: false,
                    }
                } else if let Some((_, hint)) = seeds.saved.pop() {
                    hint
                } else {
                    continue;
                };
                seeds.taken += 1;
                sources.push_back((source, seeds));
                return Some(hint);
            }
            None
        })
    }

    fn remember(
        &mut self,
        hint: &Hint,
        mut permission: Permission,
        retry_at: InstantNs,
        verified: Option<InstantNs>,
    ) -> InstantNs {
        let peer = &hint.contact.peer;
        let mut verified_at = verified;
        let mut hint = hint.clone();
        if let Some(old) = self.saved.get(peer) {
            hint.source = old.hint.source;
            if old.hint.contact == hint.contact {
                if verified.is_none() {
                    permission.until = permission.until.min(old.permission.until);
                }
                verified_at = verified.or(old.verified_at);
            } else if verified.is_none() || hint.contact.issued_at <= old.hint.contact.issued_at {
                return old.permission.until;
            }
        } else {
            let full_source = self
                .saved
                .values()
                .filter(|e| e.hint.source == hint.source)
                .count()
                >= self.limits.max_per_source;
            if full_source || self.saved.len() >= self.limits.max_contacts {
                let oldest = self
                    .saved
                    .iter()
                    .filter(|(_, e)| {
                        (!full_source || e.hint.source == hint.source)
                            && (verified.is_some() || e.verified_at.is_none())
                    })
                    .min_by_key(|(_, e)| (e.verified_at, e.permission.until))
                    .map(|(peer, _)| peer.clone());
                let Some(oldest) = oldest else {
                    return permission.until;
                };
                self.saved.remove(&oldest);
            }
        }
        let until = permission.until;
        self.saved.insert(
            peer.clone(),
            Saved {
                hint,
                verified_at,
                retry_at,
                permission,
            },
        );
        until
    }
}

impl Search {
    fn finish(mut self, outcome: SearchOutcome) -> SearchReport {
        self.report.outcome = outcome;
        self.report
    }

    // An observation can expire or be revoked while other paths are still
    // running. Evicting an entry from the saved table isn't a revocation.
    fn handoff(mut self, ctx: &Context, reader_until: InstantNs) -> SearchReport {
        for verified in &self.verified {
            let hint = &verified.hint;
            if !verified.permission.current(ctx.clock.now()) {
                self.report.denied += usize::from(verified.permission.revoked.is_cancelled());
                continue;
            }
            match ctx.check(&hint.contact, hint.referred) {
                Ok(current) => self.report.neighbors.push(Neighbor {
                    pool: ctx.pool,
                    peer: hint.contact.peer.clone(),
                    source: hint.source,
                    verified_at: verified.at,
                    valid_until: verified
                        .permission
                        .until
                        .min(current.until)
                        .min(reader_until),
                }),
                Err(Exclusion::Denied) => self.report.denied += 1,
                Err(Exclusion::Filtered) => {}
            }
        }
        let outcome = if !self.report.neighbors.is_empty() {
            SearchOutcome::VerifiedSession
        } else if self.report.denied != 0 {
            SearchOutcome::AdmissionDenied
        } else {
            SearchOutcome::NoContact
        };
        self.finish(outcome)
    }

    fn attempts_left(&self, limits: SearchLimits) -> usize {
        (limits.max_attempts - self.report.attempts)
            .min((limits.max_control_bytes - self.report.control_bytes) / limits.attempt_bytes)
    }

    fn offer(&mut self, policy: &ContactPolicy, hint: Hint, depth: usize) {
        let usage = self.report.by_source.entry(hint.source).or_default();
        if usage.contacts >= policy.limits.max_per_source {
            return;
        }
        usage.contacts += 1;
        self.report.contacts += 1;
        let contact = &hint.contact;
        if let Err(reason) = policy.ctx.check(contact, hint.referred) {
            self.report.denied += usize::from(matches!(reason, Exclusion::Denied));
            return;
        }
        if self.peers.contains(&contact.peer) || self.endpoints.contains(&contact.endpoint) {
            return;
        }
        if let Some(old) = policy.saved.get(&contact.peer)
            && ((old.retry_at > policy.ctx.clock.now()
                && old.hint.contact.endpoint == contact.endpoint)
                || (old.hint.contact != *contact
                    && old.hint.contact.issued_at >= contact.issued_at))
        {
            return;
        }
        self.peers.insert(contact.peer.clone());
        self.endpoints.insert(contact.endpoint.clone());
        usage.accepted += 1;
        self.enqueue(Work {
            hint,
            depth,
            retry: 0,
            ready: InstantNs::ZERO,
        });
    }

    fn enqueue(&mut self, work: Work) {
        self.pending.push_back(work);
        self.report.peak_pending = self.report.peak_pending.max(self.pending.len());
    }

    fn batch(
        &mut self,
        policy: &ContactPolicy,
        deadline: InstantNs,
        more_seeds: bool,
        goal: usize,
    ) -> Vec<Attempt> {
        let limits = policy.limits;
        let now = policy.ctx.clock.now();
        let max = self.attempts_left(limits).min(limits.max_concurrent);
        let mut work = Vec::new();
        let mut active = BTreeSet::new();
        for _ in 0..self.pending.len() {
            if work.len() == max {
                break;
            }
            let job = self.pending.pop_front().expect("pending job");
            let source = job.hint.source;
            if self.report.by_source[&source].attempts >= limits.max_per_source {
                continue;
            }
            if now < job.ready || !active.insert(source) {
                self.pending.push_back(job);
            } else {
                work.push(job);
            }
        }
        let n = work.len();
        if n == 0 {
            return Vec::new();
        }
        self.report.peak_concurrent = self.report.peak_concurrent.max(n);

        // Reserve a turn for waiting sources before allocating any reply.
        // In a parallel round, one path can also be returning useful leads
        // while another stalls. Leave time to try those leads.
        let waiting = self.pending.len() + usize::from(more_seeds);
        let need_referrals = self.verified.len() + 1 < goal;
        let mut end = deadline.min(now.saturating_add(policy.request_timeout));
        if waiting > 0 || (n > 1 && need_referrals) {
            let left = deadline.saturating_duration_since(now);
            end = end.min(now.saturating_add(DurationNs(left.0.div_ceil(2))));
        }
        let reserved = (n + waiting).saturating_mul(limits.attempt_bytes);
        let bytes =
            (limits.max_control_bytes - self.report.control_bytes).saturating_sub(reserved) / n;
        let slots = (limits.max_pending - self.pending.len())
            .min(limits.max_contacts - self.report.contacts)
            .saturating_sub(usize::from(more_seeds))
            / n;
        work.into_iter()
            .map(|job| {
                let usage = &self.report.by_source[&job.hint.source];
                let count = if job.depth >= limits.max_depth || !need_referrals {
                    0
                } else {
                    slots.min(limits.max_per_source - usage.contacts)
                };
                Attempt::new(job, end, count, bytes, limits.bounds)
            })
            .collect()
    }

    fn complete(
        &mut self,
        policy: &mut ContactPolicy,
        attempt: Attempt,
        reader_until: InstantNs,
        deadline: InstantNs,
        more_seeds: bool,
    ) {
        let mut work = attempt.work;
        let usage = self
            .report
            .by_source
            .get_mut(&work.hint.source)
            .expect("admitted source");
        if attempt.started {
            let bytes = policy.limits.attempt_bytes + attempt.reply.bytes;
            usage.attempts += 1;
            usage.control_bytes += bytes;
            self.report.control_bytes += bytes;
            self.report.attempts += 1;
            self.report.retries += usize::from(work.retry > 0);
            self.report.deepest_attempt = self.report.deepest_attempt.max(work.depth);
        }
        let now = policy.ctx.clock.now();
        let check = match &attempt.result {
            Some(Ok((_, grant))) if grant.current(now) => {
                Some(policy.ctx.check(&work.hint.contact, work.hint.referred))
            }
            _ => None,
        };
        let usable = matches!(check, Some(Ok(_)));
        let discarded = if usable {
            attempt.reply.received - attempt.reply.contacts.len()
        } else {
            attempt.reply.received
        };
        usage.contacts += discarded;
        self.report.contacts += discarded;
        if let Some(Err(error)) = attempt.result {
            self.report.last_error = Some(error);
        }
        match attempt.result {
            Some(Ok((verified_at, mut grant))) if usable => {
                if let Some(Ok(current)) = check {
                    grant.until = grant.until.min(current.until);
                }
                grant.until = grant.until.min(reader_until);
                grant.until = policy.remember(
                    &work.hint,
                    grant.clone(),
                    InstantNs::ZERO,
                    Some(verified_at),
                );
                let source = work.hint.source;
                self.verified.push(Verified {
                    hint: work.hint,
                    at: verified_at,
                    permission: grant,
                });
                for contact in attempt.reply.contacts {
                    self.offer(
                        policy,
                        Hint {
                            source,
                            contact,
                            referred: true,
                        },
                        work.depth + 1,
                    );
                }
            }
            Some(Ok((_, grant))) => {
                if now < policy.ctx.expiry(&work.hint.contact)
                    && (!grant.current(now) || matches!(check, Some(Err(Exclusion::Denied))))
                {
                    self.report.denied += 1;
                }
            }
            Some(Err(TransportError::Rejected)) => self.report.denied += 1,
            Some(Err(error)) if error.is_retryable_same_peer() => {
                self.report.timeouts += usize::from(error == TransportError::TimedOut);
                let Ok(mut grant) = policy.ctx.check(&work.hint.contact, work.hint.referred) else {
                    return;
                };
                grant.until = grant.until.min(reader_until);
                let upper = policy
                    .backoff_base
                    .saturating_mul(1 << work.retry.min(31))
                    .min(policy.backoff_max);
                let delay = policy
                    .rng
                    .gen_duration_ns(DurationNs(upper.0.div_ceil(2)), upper);
                work.ready = now.saturating_add(delay);
                let retry = work.retry < policy.retries && work.ready < grant.until.min(deadline);
                policy.remember(&work.hint, grant, work.ready, None);
                if retry && !more_seeds {
                    work.retry += 1;
                    self.enqueue(work);
                }
            }
            _ => {}
        }
    }
}
