//! ADR 0020 and 0021 contract tests. No registration with a transport or simulator.

mod history;
mod incoming;

use std::collections::{BTreeMap, VecDeque};
use std::future::{Future, pending};
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_host::contact::{
    Action, Admission, Contact, ContactBounds, ContactCall, ContactPolicy, Permission, Pool,
    Referrals, Restrictions, ScopedSession, ScopedSessions, SearchLimits, SearchOutcome,
};
use collective_host::{Host, HostConfig};
use collective_runtime::{BoxFuture, CancellationToken, DurationNs, InstantNs};
use collective_storage::{LocalStore, MemoryLocalStore};
use collective_transport::{EndpointDescriptor, PeerId, TransportError, TransportKind};

use crate::harness::{TestNet, block_on_driving_clock, block_on_ready};

const PUBLIC: Restrictions = Restrictions {
    local: Pool::Public,
    link: Pool::Public,
    invitation: None,
};
const BOUNDS: ContactBounds = ContactBounds {
    max_contact_bytes: 96,
    max_referrals: 8,
    lifetime: DurationNs(500),
};
const LIMITS: SearchLimits = SearchLimits {
    bounds: BOUNDS,
    timeout: DurationNs(150),
    max_control_bytes: 4096,
    attempt_bytes: 10,
    max_contacts: 32,
    max_per_source: 24,
    max_depth: 4,
    max_pending: 12,
    max_concurrent: 2,
    max_attempts: 12,
};

fn id(i: u64) -> PeerId {
    PeerId::from_u64(i)
}

fn contact(i: u64) -> Contact {
    in_pool(i, Pool::Public)
}

fn in_pool(i: u64, pool: Pool) -> Contact {
    let kind = if pool == Pool::Public {
        TransportKind::DirectTcp
    } else {
        TransportKind::Tor
    };
    Contact {
        pool,
        peer: id(i),
        endpoint: EndpointDescriptor::new(kind, id(i).into_bytes()),
        issued_at: InstantNs::ZERO,
        expires_at: InstantNs(1000),
    }
}

fn lease(until: u64) -> Permission {
    Permission {
        until: InstantNs(until),
        revoked: CancellationToken::new(),
    }
}

struct Gate {
    reader: Permission,
    introducer: Permission,
    denied: Vec<PeerId>,
    volunteers: Vec<PeerId>,
    checked: Mutex<Vec<PeerId>>,
}

impl Gate {
    fn new(volunteers: &[u64]) -> Self {
        Self {
            reader: lease(1000),
            introducer: lease(1000),
            denied: vec![],
            volunteers: volunteers.iter().copied().map(id).collect(),
            checked: Mutex::default(),
        }
    }
}

impl Admission for Gate {
    fn permit(&self, pool: Pool, action: Action<'_>) -> Option<Permission> {
        match action {
            Action::Search => Some(self.reader.clone()),
            Action::Contact(c) => {
                assert_eq!(c.pool, pool);
                (!self.denied.contains(&c.peer)).then(|| lease(1000))
            }
            Action::IntroduceTo(caller) => {
                (!caller.is_some_and(|p| self.denied.contains(p))).then(|| self.introducer.clone())
            }
        }
    }

    fn safe_route(&self, contact: &Contact) -> bool {
        self.checked.lock().unwrap().push(contact.peer.clone());
        contact.endpoint.as_bytes() != b"local-control"
    }

    fn consented(&self, contact: &Contact) -> bool {
        self.volunteers.contains(&contact.peer)
    }
}

enum Step {
    Fail(TransportError),
    Stall,
    Substitute(Contact),
    Deny,
    Lease(Permission),
    Offer(Vec<Contact>),
    LoseProof(Contact),
    HoldReply(Contact, Permission),
    Flood,
}

#[derive(Default)]
struct Sessions {
    plans: Mutex<BTreeMap<PeerId, VecDeque<Step>>>,
    dials: Mutex<Vec<(PeerId, CancellationToken)>>,
    asks: Arc<Mutex<Vec<PeerId>>>,
}

impl Sessions {
    fn next(&self, peer: u64, step: Step) {
        self.plans
            .lock()
            .unwrap()
            .entry(id(peer))
            .or_default()
            .push_back(step);
    }

    fn tried(&self) -> Vec<PeerId> {
        self.dials
            .lock()
            .unwrap()
            .iter()
            .map(|(p, _)| p.clone())
            .collect()
    }
}

impl ScopedSessions for Sessions {
    fn open<'a>(
        &'a self,
        expected: &'a Contact,
        call: &'a ContactCall,
    ) -> BoxFuture<'a, Result<Box<dyn ScopedSession>, TransportError>> {
        assert!(!call.cancel.is_cancelled());
        self.dials
            .lock()
            .unwrap()
            .push((expected.peer.clone(), call.cancel.clone()));
        let step = self
            .plans
            .lock()
            .unwrap()
            .get_mut(&expected.peer)
            .and_then(VecDeque::pop_front)
            .unwrap_or(Step::Offer(Vec::new()));
        Box::pin(async move {
            match step {
                Step::Fail(e) => Err(e),
                Step::Stall => pending().await,
                step => Ok(Box::new(Session {
                    expected: expected.clone(),
                    step,
                    asks: self.asks.clone(),
                    live: true,
                }) as Box<dyn ScopedSession>),
            }
        })
    }
}

struct Session {
    expected: Contact,
    step: Step,
    asks: Arc<Mutex<Vec<PeerId>>>,
    live: bool,
}

impl ScopedSession for Session {
    fn verified_contact(&self) -> Option<&Contact> {
        match &self.step {
            Step::Substitute(other) => Some(other),
            _ => self.live.then_some(&self.expected),
        }
    }

    fn admission(&self) -> Option<Permission> {
        match &self.step {
            Step::Deny => None,
            Step::Lease(grant) | Step::HoldReply(_, grant) => Some(grant.clone()),
            _ => Some(lease(1000)),
        }
    }

    fn introductions<'a>(
        &'a mut self,
        _: &'a ContactCall,
        reply: &'a mut Referrals,
    ) -> BoxFuture<'a, Result<(), TransportError>> {
        self.asks.lock().unwrap().push(self.expected.peer.clone());
        Box::pin(async move {
            match &self.step {
                Step::Lease(_) => {}
                Step::Offer(contacts) => {
                    for c in contacts {
                        if reply.remaining_contacts() == 0
                            || reply.remaining_bytes() < c.control_bytes()
                        {
                            break;
                        }
                        reply.push(c.clone())?;
                    }
                }
                Step::LoseProof(c) => {
                    reply.push(c.clone())?;
                    self.live = false;
                }
                Step::HoldReply(c, _) => {
                    reply.push(c.clone())?;
                    pending::<()>().await;
                }
                Step::Flood => {
                    for i in 100..10_000 {
                        reply.push(contact(i))?;
                    }
                }
                _ => panic!("asked before live proof and mutual admission"),
            }
            Ok(())
        })
    }
}

fn host(net: &TestNet, seed: u64, retries: u32) -> Host {
    net.host(
        HostConfig::new(id(0))
            .with_request_timeout(DurationNs(100))
            .with_max_retries_per_peer(retries)
            .with_retry_backoff(DurationNs(8), DurationNs(16)),
        seed,
        Arc::new(MemoryLocalStore::unlimited()),
    )
}

fn policy(
    host: &Host,
    limits: SearchLimits,
    gate: Gate,
    sessions: &Arc<Sessions>,
) -> ContactPolicy {
    host.contact_policy(PUBLIC, limits, Arc::new(gate), sessions.clone())
        .unwrap()
}

fn assert_send<T: Send>(value: T) -> T {
    value
}

#[test]
fn opt_in_search_does_not_enroll_the_reader_or_change_explicit_peers() {
    let net = TestNet::new();
    let (reader, store, dag) = net.publish_sample_public(id(0), 1, false);
    reader.set_known_peers([id(9)]);
    let before = block_on_ready(store.storage_usage()).unwrap();
    let sessions = Arc::new(Sessions::default());
    let mut contacts = policy(&reader, LIMITS, Gate::new(&[]), &sessions);
    reader.start().unwrap();
    net.spawner.run_until_stalled();
    let root = dag.published.root_ref.cid();
    block_on_ready(reader.fetch_object_bytes(root)).unwrap();
    assert!(sessions.tried().is_empty());
    assert!(net.transport.recorded_calls().is_empty());

    let report = block_on_ready(assert_send(contacts.search(
        &BTreeMap::from([(10, vec![contact(1)])]),
        1,
        &CancellationToken::new(),
    )));
    assert_eq!(report.outcome, SearchOutcome::VerifiedSession);
    assert_eq!(report.neighbors[0].peer, id(1));
    assert!(sessions.asks.lock().unwrap().is_empty());
    assert_eq!(reader.known_peers(), [id(9)]);
    assert!(reader.tracked_roots().is_empty());
    assert_eq!(block_on_ready(store.storage_usage()).unwrap(), before);
    assert!(net.transport.recorded_calls().is_empty());
    let other = net.host(
        HostConfig::new(id(2)).with_known_peers([id(0)]),
        2,
        Arc::new(MemoryLocalStore::unlimited()),
    );
    assert!(block_on_ready(other.fetch_object_bytes(root)).is_err());
    reader.shutdown();
}

#[test]
fn scope_and_route_checks_precede_lookup_and_only_consented_neighbors_cross_the_seam() {
    let net = TestNet::new();
    let reader = host(&net, 1, 0);
    let sessions = Arc::new(Sessions::default());
    let private = Pool::Private(7);
    let scope = Restrictions {
        local: Pool::TorOnly,
        link: Pool::Public,
        invitation: Some(private),
    };
    assert!(
        Restrictions {
            link: Pool::Private(8),
            ..scope
        }
        .resolve()
        .is_err()
    );
    assert!(
        Restrictions {
            link: private,
            ..PUBLIC
        }
        .resolve()
        .is_err()
    );
    assert_eq!(
        Restrictions {
            link: Pool::TorOnly,
            ..PUBLIC
        }
        .resolve(),
        Ok(Pool::TorOnly)
    );
    let mut gate = Gate::new(&[9, 10, 11]);
    gate.denied.push(id(5));
    let gate = Arc::new(gate);
    let mut p = reader
        .contact_policy(scope, LIMITS, gate.clone(), sessions.clone())
        .unwrap();
    let candidate = |i| in_pool(i, private);
    let mut direct = candidate(1);
    direct.endpoint.kind = TransportKind::DirectTcp;
    let mut unsafe_route = candidate(2);
    unsafe_route.endpoint = EndpointDescriptor::from_static(TransportKind::Tor, b"local-control");
    let mut duplicate = candidate(4);
    duplicate.endpoint = candidate(3).endpoint;
    let hints = BTreeMap::from([(
        1,
        vec![
            contact(12),
            in_pool(13, Pool::TorOnly),
            in_pool(14, Pool::Private(8)),
            candidate(0),
            direct,
            unsafe_route,
            candidate(3),
            candidate(3),
            duplicate,
            candidate(5),
            candidate(6),
            candidate(7),
        ],
    )]);
    sessions.next(3, Step::Substitute(in_pool(3, Pool::Private(8))));
    sessions.next(6, Step::Deny);
    sessions.next(
        7,
        Step::Offer(vec![
            candidate(8),
            candidate(9),
            contact(10),
            in_pool(11, Pool::Private(8)),
        ]),
    );
    let r = block_on_ready(p.search(&hints, 5, &CancellationToken::new()));
    assert_eq!(r.outcome, SearchOutcome::VerifiedSession);
    assert_eq!(r.denied, 2);
    assert!(r.neighbors.iter().all(|n| n.pool == private));
    assert_eq!(sessions.tried(), [id(3), id(6), id(7), id(9)]);
    assert_eq!(*sessions.asks.lock().unwrap(), [id(7), id(9)]);
    let checked = gate.checked.lock().unwrap();
    for i in [0, 1, 10, 11, 12, 13, 14] {
        assert!(!checked.contains(&id(i)));
    }
    assert!(reader.known_peers().is_empty());
}

#[test]
fn invalid_live_binding_discards_even_a_complete_reply() {
    let net = TestNet::new();
    let sessions = Arc::new(Sessions::default());
    sessions.next(1, Step::Substitute(contact(3)));
    sessions.next(2, Step::LoseProof(contact(4)));
    let reader = host(&net, 1, 0);
    let mut p = policy(&reader, LIMITS, Gate::new(&[4]), &sessions);
    let hints = BTreeMap::from([(1, vec![contact(1), contact(2)])]);
    let r = block_on_ready(p.search(&hints, 4, &CancellationToken::new()));
    assert_eq!(r.outcome, SearchOutcome::NoContact);
    assert_eq!(sessions.tried(), [id(1), id(2)]);
    assert_eq!(*sessions.asks.lock().unwrap(), [id(2)]);
    assert_eq!(
        r.control_bytes,
        2 * LIMITS.attempt_bytes + contact(4).control_bytes()
    );
}

#[test]
fn cycles_stale_routes_and_descendants_share_the_intake_and_depth_caps() {
    let net = TestNet::new();
    let sessions = Arc::new(Sessions::default());
    let mut stale = contact(5);
    stale.expires_at = InstantNs::ZERO;
    let mut future = contact(6);
    future.issued_at = InstantNs(1);
    let mut oversized = contact(7);
    oversized.endpoint = EndpointDescriptor::new(TransportKind::DirectTcp, vec![0; 128]);
    sessions.next(
        1,
        Step::Offer(vec![contact(2), stale, contact(2), future, oversized]),
    );
    sessions.next(2, Step::Offer(vec![contact(1), contact(3)]));
    sessions.next(3, Step::Offer(vec![contact(4)]));
    let limits = SearchLimits {
        max_depth: 2,
        ..LIMITS
    };
    let reader = host(&net, 1, 0);
    let mut p = policy(
        &reader,
        limits,
        Gate::new(&[1, 2, 3, 4, 5, 6, 7]),
        &sessions,
    );
    let r = block_on_ready(p.search(
        &BTreeMap::from([(42, vec![contact(1)])]),
        5,
        &CancellationToken::new(),
    ));
    assert_eq!(sessions.tried(), [id(1), id(2), id(3)]);
    assert_eq!(*sessions.asks.lock().unwrap(), [id(1), id(2)]);
    assert_eq!(r.deepest_attempt, 2);
    assert_eq!(r.contacts, 8);
    assert_eq!(r.by_source[&42].accepted, 3);
    assert!(r.neighbors.iter().all(|n| n.source == 42));
}

#[test]
fn an_independent_hint_gets_a_turn_even_with_one_slot_and_a_stalled_source() {
    let run = |seed| {
        let net = TestNet::new();
        let sessions = Arc::new(Sessions::default());
        sessions.next(1, Step::Stall);
        let hints = BTreeMap::from([
            (1, (1..1000).map(contact).collect()),
            (2, vec![contact(1001)]),
        ]);
        let limits = SearchLimits {
            timeout: DurationNs(40),
            max_control_bytes: 20,
            max_attempts: 2,
            max_pending: 1,
            max_contacts: 4,
            ..LIMITS
        };
        let reader = host(&net, seed, 2);
        let mut p = policy(&reader, limits, Gate::new(&[]), &sessions);
        let r = block_on_driving_clock(
            &net.clock,
            &net.spawner,
            p.search(&hints, 2, &CancellationToken::new()),
        );
        assert_eq!(r.outcome, SearchOutcome::VerifiedSession);
        assert_eq!(r.neighbors[0].peer, id(1001));
        assert_eq!(r.attempts, 2);
        assert_eq!(r.peak_pending, 1);
        assert_eq!(r.control_bytes, 20);
        assert_eq!(r.timeouts, 1);
        assert!(r.elapsed < limits.timeout);
        (sessions.tried(), r)
    };
    assert_eq!(run(1), run(1));
    let firsts: Vec<_> = (1..=8).map(|seed| run(seed).0[0].clone()).collect();
    assert!(firsts.contains(&id(1)) && firsts.contains(&id(1001)));
}

#[test]
fn a_parallel_stall_leaves_time_to_use_the_other_sources_introduction() {
    let net = TestNet::new();
    let reader = host(&net, 1, 0);
    let sessions = Arc::new(Sessions::default());
    sessions.next(1, Step::Stall);
    sessions.next(2, Step::Offer(vec![contact(3)]));
    let hints = BTreeMap::from([(1, vec![contact(1)]), (2, vec![contact(2)])]);
    let limits = SearchLimits {
        timeout: DurationNs(40),
        ..LIMITS
    };
    let mut p = policy(&reader, limits, Gate::new(&[3]), &sessions);
    let r = block_on_driving_clock(
        &net.clock,
        &net.spawner,
        p.search(&hints, 2, &CancellationToken::new()),
    );
    assert_eq!(
        r.neighbors.iter().map(|n| &n.peer).collect::<Vec<_>>(),
        [&id(2), &id(3)]
    );
    assert_eq!(r.by_source[&2].attempts, 2);
    assert!(r.elapsed < limits.timeout);
}

#[test]
fn floods_cannot_expand_the_queue_or_reset_the_original_sources_allowance() {
    let net = TestNet::new();
    let hints = BTreeMap::from([(1, vec![contact(1)])]);
    for (limits, expected) in [
        (
            SearchLimits {
                max_pending: 3,
                ..LIMITS
            },
            3,
        ),
        (
            SearchLimits {
                max_contacts: 3,
                ..LIMITS
            },
            2,
        ),
        (
            SearchLimits {
                max_per_source: 2,
                ..LIMITS
            },
            1,
        ),
    ] {
        let sessions = Arc::new(Sessions::default());
        sessions.next(1, Step::Flood);
        let reader = host(&net, 1, 2);
        let mut p = policy(&reader, limits, Gate::new(&[100, 101, 102]), &sessions);
        let r = block_on_ready(p.search(&hints, 10, &CancellationToken::new()));
        assert_eq!(r.outcome, SearchOutcome::NoContact);
        assert_eq!(r.last_error, Some(TransportError::MalformedResponse));
        assert_eq!(r.attempts, 1);
        assert_eq!(r.contacts, 1 + expected);
        assert_eq!(
            r.control_bytes,
            LIMITS.attempt_bytes + expected * contact(1).control_bytes()
        );
    }
    let sessions = Arc::new(Sessions::default());
    sessions.next(1, Step::Flood);
    let reader = host(&net, 1, 2);
    let limits = SearchLimits {
        max_control_bytes: 70,
        ..LIMITS
    };
    let mut p = policy(&reader, limits, Gate::new(&[100]), &sessions);
    let r = block_on_ready(p.search(&hints, 10, &CancellationToken::new()));
    assert_eq!(r.control_bytes, limits.max_control_bytes);
    assert_eq!(r.attempts, 1);
    assert!(r.neighbors.is_empty());
}

#[test]
fn retries_and_descendants_cannot_replenish_attempts_bytes_or_time() {
    let hints = BTreeMap::from([(1, vec![contact(1)])]);
    let cost = 3 * LIMITS.attempt_bytes + 2 * contact(1).control_bytes();
    for limits in [
        SearchLimits {
            max_control_bytes: cost,
            ..LIMITS
        },
        SearchLimits {
            max_attempts: 3,
            ..LIMITS
        },
        SearchLimits {
            max_per_source: 3,
            ..LIMITS
        },
    ] {
        let net = TestNet::new();
        let sessions = Arc::new(Sessions::default());
        sessions.next(1, Step::Offer(vec![contact(2)]));
        sessions.next(2, Step::Fail(TransportError::Overloaded));
        sessions.next(2, Step::Offer(vec![contact(3)]));
        let reader = host(&net, 1, 2);
        let mut p = policy(&reader, limits, Gate::new(&[2, 3]), &sessions);
        let r = block_on_driving_clock(
            &net.clock,
            &net.spawner,
            p.search(&hints, 4, &CancellationToken::new()),
        );
        assert_eq!(sessions.tried(), [id(1), id(2), id(2)]);
        assert_eq!(r.attempts, 3);
        assert_eq!(r.retries, 1);
        assert_eq!(r.control_bytes, cost);
        assert_eq!(r.by_source[&1].attempts, 3);
        assert!((DurationNs(4)..=DurationNs(8)).contains(&r.elapsed));
    }
    let net = TestNet::new();
    let sessions = Arc::new(Sessions::default());
    sessions.next(1, Step::Stall);
    sessions.next(1, Step::Stall);
    let reader = host(&net, 1, 3);
    let mut p = policy(&reader, LIMITS, Gate::new(&[]), &sessions);
    let r = block_on_driving_clock(
        &net.clock,
        &net.spawner,
        p.search(&hints, 1, &CancellationToken::new()),
    );
    assert_eq!(r.outcome, SearchOutcome::NoContact);
    assert!(r.deadline_reached);
    assert_eq!(r.elapsed, LIMITS.timeout);
    assert_eq!((r.attempts, r.timeouts), (2, 2));
    assert_eq!(net.clock.pending_timers(), 0);
}

#[test]
fn a_returning_reader_reopens_saved_contacts_after_backoff_but_cannot_renew_by_replay() {
    let net = TestNet::new();
    let sessions = Arc::new(Sessions::default());
    let reader = host(&net, 3, 0);
    let mut p = policy(&reader, LIMITS, Gate::new(&[]), &sessions);
    let mut search = |contacts| block_on_ready(p.search(&contacts, 1, &CancellationToken::new()));
    let hints = BTreeMap::from([(1, vec![contact(1)])]);
    let first = search(hints.clone());
    assert_eq!(first.neighbors[0].valid_until, InstantNs(500));
    net.clock.advance(DurationNs(20));
    sessions.next(1, Step::Fail(TransportError::TimedOut));
    assert_eq!(search(BTreeMap::new()).outcome, SearchOutcome::NoContact);
    assert_eq!(search(hints.clone()).attempts, 0);
    net.clock.advance(DurationNs(8));
    let returned = search(BTreeMap::new());
    assert_eq!(returned.neighbors[0].verified_at, InstantNs(28));
    assert_eq!(returned.neighbors[0].valid_until, InstantNs(500));
    net.clock.advance_to(InstantNs(490));
    let repeated = search(BTreeMap::from([(2, vec![contact(1)])]));
    assert_eq!(repeated.neighbors[0].valid_until, InstantNs(500));
    net.clock.advance_to(InstantNs(500));
    assert_eq!(search(hints).attempts, 0);
    let mut renewed = contact(1);
    renewed.issued_at = InstantNs(500);
    renewed.expires_at = InstantNs(540);
    renewed.endpoint = contact(10).endpoint;
    let refreshed = search(BTreeMap::from([(1, vec![renewed])]));
    assert_eq!(refreshed.neighbors[0].valid_until, InstantNs(540));
    net.clock.advance_to(InstantNs(540));
    assert_eq!(search(BTreeMap::new()).outcome, SearchOutcome::NoContact);
    assert_eq!(sessions.tried(), vec![id(1); 5]);
}

#[test]
fn expiry_ends_stalled_work_without_confusing_a_stale_route_with_denied_admission() {
    for (contact_until, admission_until, outcome) in [
        (10, 100, SearchOutcome::NoContact),
        (100, 10, SearchOutcome::AdmissionDenied),
    ] {
        let net = TestNet::new();
        let reader = host(&net, 1, 2);
        let sessions = Arc::new(Sessions::default());
        sessions.next(1, Step::Stall);
        let mut gate = Gate::new(&[]);
        gate.reader = lease(admission_until);
        let mut c = contact(1);
        c.expires_at = InstantNs(contact_until);
        let mut p = policy(&reader, LIMITS, gate, &sessions);
        let r = block_on_driving_clock(
            &net.clock,
            &net.spawner,
            p.search(
                &BTreeMap::from([(1, vec![c])]),
                1,
                &CancellationToken::new(),
            ),
        );
        assert_eq!(r.elapsed, DurationNs(10));
        assert_eq!(r.outcome, outcome);
        assert_eq!(r.attempts, 1);
        assert!(sessions.dials.lock().unwrap()[0].1.is_cancelled());
    }
}

#[test]
fn cancellation_drops_parallel_attempts_and_never_starts_the_queue() {
    let net = TestNet::new();
    let sessions = Arc::new(Sessions::default());
    let hints = BTreeMap::from([
        (1, vec![contact(1)]),
        (2, vec![contact(2)]),
        (3, vec![contact(3)]),
    ]);
    for i in 1..=3 {
        sessions.next(i, Step::Stall);
    }
    let reader = host(&net, 1, 2);
    let mut p = policy(&reader, LIMITS, Gate::new(&[]), &sessions);
    let cancel = CancellationToken::new();
    let mut search = pin!(p.search(&hints, 3, &cancel));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(search.as_mut().poll(&mut cx).is_pending());
    assert_eq!(sessions.tried().len(), 2);
    cancel.cancel();
    let Poll::Ready(r) = search.as_mut().poll(&mut cx) else {
        panic!("cancelled")
    };
    assert_eq!(r.outcome, SearchOutcome::Cancelled);
    assert_eq!((r.attempts, r.peak_concurrent, r.peak_pending), (2, 2, 3));
    assert!(
        sessions
            .dials
            .lock()
            .unwrap()
            .iter()
            .all(|(_, c)| c.is_cancelled())
    );
    assert_eq!(net.clock.pending_timers(), 0);
}

#[test]
fn denial_precedes_private_lookup_and_revocation_discards_in_flight_referrals() {
    let net = TestNet::new();
    let reader = host(&net, 1, 0);
    let sessions = Arc::new(Sessions::default());
    let pool = Pool::Private(17);
    let scope = Restrictions {
        invitation: Some(pool),
        ..PUBLIC
    };
    let gate = Arc::new(Gate::new(&[2]));
    let hints = BTreeMap::from([(1, vec![in_pool(1, pool)])]);
    let mut p = reader
        .contact_policy(scope, LIMITS, gate.clone(), sessions.clone())
        .unwrap();
    let cancel = CancellationToken::new();
    for revoke in [false, true] {
        let proof = lease(30);
        sessions.next(1, Step::HoldReply(in_pool(2, pool), proof.clone()));
        let mut search = pin!(p.search(&hints, 2, &cancel));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(search.as_mut().poll(&mut cx).is_pending());
        if revoke {
            gate.reader.revoked.cancel();
        } else {
            proof.revoked.cancel();
        }
        let Poll::Ready(r) = search.as_mut().poll(&mut cx) else {
            panic!("revoked")
        };
        assert_eq!(r.outcome, SearchOutcome::AdmissionDenied);
        assert_eq!(
            r.control_bytes,
            LIMITS.attempt_bytes + contact(2).control_bytes()
        );
        assert!(r.neighbors.is_empty());
    }
    gate.checked.lock().unwrap().clear();
    let denied = block_on_ready(p.search(&hints, 2, &cancel));
    assert_eq!(denied.outcome, SearchOutcome::AdmissionDenied);
    assert!(gate.checked.lock().unwrap().is_empty());
    assert_eq!(sessions.tried(), [id(1), id(1)]);
}

#[test]
fn full_cache_preserves_verified_contacts_on_unverified_timeouts_and_reserves_newcomers() {
    // Full table: an unverified timeout must not evict verified contacts.
    let net = TestNet::new();
    let reader = host(&net, 1, 0);
    let sessions = Arc::new(Sessions::default());
    let limits = SearchLimits {
        max_contacts: 2,
        max_per_source: 2,
        max_concurrent: 1,
        ..LIMITS
    };
    let mut p = policy(&reader, limits, Gate::new(&[]), &sessions);
    let cancel = CancellationToken::new();
    assert_eq!(
        block_on_ready(p.search(&BTreeMap::from([(1, vec![contact(1)])]), 1, &cancel)).outcome,
        SearchOutcome::VerifiedSession
    );
    net.clock.advance(DurationNs(1));
    assert_eq!(
        block_on_ready(p.search(&BTreeMap::from([(2, vec![contact(2)])]), 1, &cancel)).outcome,
        SearchOutcome::VerifiedSession
    );
    net.clock.advance(DurationNs(1));
    sessions.next(3, Step::Fail(TransportError::TimedOut));
    let before = sessions.tried().len();
    let probe = block_on_ready(p.search(&BTreeMap::from([(3, vec![contact(3)])]), 2, &cancel));
    assert_eq!(probe.outcome, SearchOutcome::VerifiedSession);
    assert_eq!(sessions.tried()[before], id(3));
    net.clock.advance(DurationNs(1));
    let warm = block_on_ready(p.search(&BTreeMap::new(), 2, &cancel));
    let mut peers: Vec<_> = warm.neighbors.iter().map(|n| n.peer.clone()).collect();
    peers.sort();
    assert_eq!(peers, [id(1), id(2)]);

    // Newcomer reservation against a warm, full cache: the newcomer gets the
    // first turn and replaces the oldest verified entry once verified.
    net.clock.advance(DurationNs(1));
    let before = sessions.tried().len();
    let fresh = block_on_ready(p.search(&BTreeMap::from([(4, vec![contact(4)])]), 1, &cancel));
    assert_eq!(fresh.outcome, SearchOutcome::VerifiedSession);
    assert_eq!(sessions.tried()[before..], [id(4)]);
    let after = block_on_ready(p.search(&BTreeMap::new(), 2, &cancel));
    let mut peers: Vec<_> = after.neighbors.iter().map(|n| n.peer.clone()).collect();
    peers.sort();
    assert_eq!(peers, [id(2), id(4)]);

    // Full per-source share: an unverified timeout from the same source must
    // not evict that source's verified contact even when the table has room.
    let net = TestNet::new();
    let reader = host(&net, 1, 0);
    let sessions = Arc::new(Sessions::default());
    let limits = SearchLimits {
        max_contacts: 4,
        max_per_source: 1,
        max_concurrent: 1,
        ..LIMITS
    };
    let mut p = policy(&reader, limits, Gate::new(&[]), &sessions);
    assert_eq!(
        block_on_ready(p.search(&BTreeMap::from([(1, vec![contact(1)])]), 1, &cancel)).outcome,
        SearchOutcome::VerifiedSession
    );
    net.clock.advance(DurationNs(1));
    sessions.next(2, Step::Fail(TransportError::TimedOut));
    assert_eq!(
        block_on_ready(p.search(&BTreeMap::from([(1, vec![contact(2)])]), 1, &cancel)).outcome,
        SearchOutcome::NoContact
    );
    net.clock.advance(DurationNs(1));
    let kept = block_on_ready(p.search(&BTreeMap::new(), 1, &cancel));
    assert_eq!(kept.outcome, SearchOutcome::VerifiedSession);
    assert_eq!(kept.neighbors[0].peer, id(1));
}

#[test]
fn verified_session_refreshes_valid_until_when_admission_lease_renews() {
    struct RenewingGate {
        reader: Mutex<Permission>,
    }

    impl Admission for RenewingGate {
        fn permit(&self, _: Pool, action: Action<'_>) -> Option<Permission> {
            match action {
                Action::Search => Some(self.reader.lock().unwrap().clone()),
                Action::Contact(_) => Some(lease(1000)),
                Action::IntroduceTo(_) => None,
            }
        }

        fn safe_route(&self, _: &Contact) -> bool {
            true
        }

        fn consented(&self, _: &Contact) -> bool {
            false
        }
    }

    let net = TestNet::new();
    let reader = host(&net, 1, 0);
    let sessions = Arc::new(Sessions::default());
    let gate = Arc::new(RenewingGate {
        reader: Mutex::new(lease(100)),
    });
    let mut p = reader
        .contact_policy(PUBLIC, LIMITS, gate.clone(), sessions.clone())
        .unwrap();
    let cancel = CancellationToken::new();
    let hints = BTreeMap::from([(1, vec![contact(1)])]);

    // Initial verified session is bounded by the shorter session lease (80).
    sessions.next(1, Step::Lease(lease(80)));
    let first = block_on_ready(p.search(&hints, 1, &cancel));
    assert_eq!(first.neighbors[0].valid_until, InstantNs(80));

    // Renewing both leases before expiry refreshes valid_until on a live
    // verified session, still capped by reader lease, then contact lifetime.
    net.clock.advance(DurationNs(40));
    *gate.reader.lock().unwrap() = lease(300);
    sessions.next(1, Step::Lease(lease(600)));
    let renewed = block_on_ready(p.search(&BTreeMap::new(), 1, &cancel));
    assert_eq!(renewed.neighbors[0].valid_until, InstantNs(300));

    net.clock.advance(DurationNs(10));
    *gate.reader.lock().unwrap() = lease(900);
    sessions.next(1, Step::Lease(lease(900)));
    let capped_by_lifetime = block_on_ready(p.search(&BTreeMap::new(), 1, &cancel));
    assert_eq!(capped_by_lifetime.neighbors[0].valid_until, InstantNs(500));

    // Contact expires_at still caps valid_until below local lifetime.
    let mut shorter = contact(2);
    shorter.expires_at = InstantNs(420);
    sessions.next(2, Step::Lease(lease(100)));
    let initial_short = block_on_ready(p.search(&BTreeMap::from([(2, vec![shorter])]), 1, &cancel));
    assert_eq!(initial_short.neighbors[0].valid_until, InstantNs(100));
    sessions.next(2, Step::Lease(lease(900)));
    let capped_by_expiry = block_on_ready(p.search(&BTreeMap::new(), 2, &cancel));
    let n2 = capped_by_expiry
        .neighbors
        .iter()
        .find(|n| n.peer == id(2))
        .unwrap();
    assert_eq!(n2.valid_until, InstantNs(420));

    // An unverified retryable failure does not extend a shorter cached lease.
    let net = TestNet::new();
    let reader = host(&net, 1, 0);
    let sessions = Arc::new(Sessions::default());
    let gate = Arc::new(RenewingGate {
        reader: Mutex::new(lease(80)),
    });
    let mut p = reader
        .contact_policy(PUBLIC, LIMITS, gate.clone(), sessions.clone())
        .unwrap();
    let first = block_on_ready(p.search(&hints, 1, &cancel));
    assert_eq!(first.neighbors[0].valid_until, InstantNs(80));
    net.clock.advance(DurationNs(40));
    *gate.reader.lock().unwrap() = lease(300);
    sessions.next(1, Step::Fail(TransportError::TimedOut));
    assert_eq!(
        block_on_ready(p.search(&BTreeMap::new(), 1, &cancel)).outcome,
        SearchOutcome::NoContact
    );
    net.clock.advance_to(InstantNs(80));
    let expired = block_on_ready(p.search(&BTreeMap::new(), 1, &cancel));
    assert_eq!(expired.outcome, SearchOutcome::NoContact);
    assert_eq!(expired.attempts, 0);
}

#[test]
fn parallel_round_does_not_misclassify_an_expired_verified_contact_as_denied() {
    let limits = SearchLimits {
        timeout: DurationNs(40),
        max_concurrent: 2,
        ..LIMITS
    };
    let cancel = CancellationToken::new();

    // Fast-verifying contact expires while a sibling stalls: NoContact, not denied.
    let net = TestNet::new();
    let reader = host(&net, 1, 0);
    let sessions = Arc::new(Sessions::default());
    let mut expiring = contact(1);
    expiring.expires_at = InstantNs(10);
    sessions.next(2, Step::Stall);
    let hints = BTreeMap::from([(1, vec![expiring]), (2, vec![contact(2)])]);
    let mut p = policy(&reader, limits, Gate::new(&[]), &sessions);
    let r = block_on_driving_clock(&net.clock, &net.spawner, p.search(&hints, 2, &cancel));
    assert_eq!(r.outcome, SearchOutcome::NoContact);
    assert_eq!(r.denied, 0);
    assert!(r.neighbors.is_empty());
    assert_eq!(r.attempts, 2);
    assert_eq!(r.timeouts, 1);

    // Contrast: when the contact is still valid but its session admission
    // expires while the sibling stalls, classify it as AdmissionDenied.
    let net = TestNet::new();
    let reader = host(&net, 1, 0);
    let sessions = Arc::new(Sessions::default());
    let mut still_valid = contact(1);
    still_valid.expires_at = InstantNs(100);
    sessions.next(1, Step::Lease(lease(10)));
    sessions.next(2, Step::Stall);
    let hints = BTreeMap::from([(1, vec![still_valid]), (2, vec![contact(2)])]);
    let mut p = policy(&reader, limits, Gate::new(&[]), &sessions);
    let r = block_on_driving_clock(&net.clock, &net.spawner, p.search(&hints, 2, &cancel));
    assert_eq!(r.outcome, SearchOutcome::AdmissionDenied);
    assert_eq!(r.denied, 1);
    assert!(r.neighbors.is_empty());
}
