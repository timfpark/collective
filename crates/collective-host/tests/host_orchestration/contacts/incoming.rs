use std::future::ready;

use collective_host::contact::{IncomingLimits, IncomingSession};
use collective_transport::PeerContext;

use super::*;

const INCOMING: IncomingLimits = IncomingLimits {
    bounds: BOUNDS,
    max_request_bytes: 16,
    max_reply_bytes: 96,
    timeout: DurationNs(20),
    window: DurationNs(60),
    max_requests: 4,
    max_per_source: 2,
    max_concurrent: 2,
};

struct SuppliedSession(PeerContext, Option<PeerId>);

impl IncomingSession for SuppliedSession {
    fn context(&self) -> &PeerContext {
        &self.0
    }

    fn caller(&self, _: Pool, _: &PeerId) -> Result<Option<&PeerId>, TransportError> {
        Ok(self.1.as_ref())
    }
}

fn caller(peer: u64) -> SuppliedSession {
    SuppliedSession(
        PeerContext::new(TransportKind::DirectTcp, CancellationToken::new()),
        Some(id(peer)),
    )
}

fn member(peer: u64) -> SuppliedSession {
    SuppliedSession(
        PeerContext::new(TransportKind::Tor, CancellationToken::new()),
        Some(id(peer)),
    )
}

#[test]
fn reply_is_a_bounded_sample_of_consenting_same_pool_volunteers_only() {
    let net = TestNet::new();
    let host = host(&net, 1, 0);
    let gate = Arc::new(Gate::new(&[0, 1, 2, 3, 4, 5, 6]));
    let service = host.introducer(PUBLIC, INCOMING, gate).unwrap();
    let volunteers = [
        contact(0),
        contact(1),
        contact(2),
        contact(2),
        in_pool(3, Pool::Private(7)),
        contact(7),
        contact(4),
        contact(5),
        contact(6),
    ];
    let result = block_on_ready(service.reply(Pool::Public, &caller(1), 8, |cap| {
        assert_eq!(cap, BOUNDS.max_referrals);
        ready(Ok(volunteers.as_slice()))
    }))
    .unwrap();
    assert_eq!(
        result.iter().map(|c| c.peer.clone()).collect::<Vec<_>>(),
        [id(2), id(4)]
    );
    assert_eq!(
        result.iter().map(Contact::control_bytes).sum::<usize>(),
        INCOMING.max_reply_bytes
    );
}

#[test]
fn private_and_oversized_probes_are_denied_before_sampling() {
    let net = TestNet::new();
    let host = host(&net, 1, 0);
    let mut gate = Gate::new(&[5]);
    gate.denied.push(id(1));
    let pool = Pool::Private(7);
    let service = host
        .introducer(
            Restrictions {
                invitation: Some(pool),
                ..PUBLIC
            },
            INCOMING,
            Arc::new(gate),
        )
        .unwrap();
    for (scope, sender, len) in [
        (
            pool,
            SuppliedSession(
                PeerContext::new(TransportKind::Tor, CancellationToken::new()),
                None,
            ),
            1,
        ),
        (pool, member(1), 1),
        (pool, caller(2), 1),
        (Pool::Private(8), member(2), 1),
        (pool, member(2), 17),
    ] {
        let result = block_on_ready(service.reply(scope, &sender, len, |_| async {
            panic!("denied caller reached the volunteer list")
        }));
        assert!(matches!(result, Err(TransportError::Rejected)));
    }
    let allowed = [in_pool(5, pool)];
    let result =
        block_on_ready(service.reply(pool, &member(2), 1, |_| ready(Ok(&allowed[..])))).unwrap();
    assert_eq!(result[0].peer, id(5));
}

#[test]
fn one_caller_cannot_occupy_every_slot_or_spend_the_anonymous_reserve() {
    let net = TestNet::new();
    let host = host(&net, 1, 0);
    let service = host
        .introducer(PUBLIC, INCOMING, Arc::new(Gate::new(&[])))
        .unwrap();
    let first = caller(1);
    let anonymous = PeerContext::new(TransportKind::DirectTcp, CancellationToken::new());
    let request = |peer: &dyn IncomingSession| {
        block_on_ready(service.reply(Pool::Public, peer, 8, |_| ready(Ok(&[][..]))))
    };
    let mut active = pin!(service.reply(Pool::Public, &first, 8, |_| pending()));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(active.as_mut().poll(&mut cx).is_pending());
    assert!(matches!(request(&first), Err(TransportError::Overloaded)));
    assert!(matches!(
        request(&caller(2)),
        Err(TransportError::Overloaded)
    ));
    net.clock.advance(INCOMING.timeout);
    assert!(matches!(
        active.as_mut().poll(&mut cx),
        Poll::Ready(Err(TransportError::TimedOut))
    ));
    request(&first).unwrap();
    assert!(matches!(request(&first), Err(TransportError::Overloaded)));
    request(&caller(2)).unwrap();
    assert!(matches!(
        request(&caller(3)),
        Err(TransportError::Overloaded)
    ));
    request(&anonymous).unwrap();
    assert!(matches!(
        request(&anonymous),
        Err(TransportError::Overloaded)
    ));
    net.clock.advance(INCOMING.window);
    request(&first).unwrap();
}

#[test]
fn withdrawing_one_role_does_not_cancel_the_other_or_the_host() {
    let net = TestNet::new();
    let host = host(&net, 1, 0);
    let sessions = Arc::new(Sessions::default());
    let gate = Arc::new(Gate::new(&[2]));
    let service = host.introducer(PUBLIC, INCOMING, gate.clone()).unwrap();
    let mut reader = host
        .contact_policy(PUBLIC, LIMITS, gate, sessions.clone())
        .unwrap();
    let withdrawal = reader.withdrawal();
    let hints = BTreeMap::from([(1, vec![contact(1)])]);
    sessions.next(1, Step::Stall);
    let cancel = CancellationToken::new();
    let mut search = pin!(reader.search(&hints, 1, &cancel));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(search.as_mut().poll(&mut cx).is_pending());
    withdrawal.cancel();
    assert_eq!(block_on_ready(search).outcome, SearchOutcome::Cancelled);
    let volunteers = [contact(2)];
    let result =
        block_on_ready(service.reply(Pool::Public, &caller(1), 8, |_| ready(Ok(&volunteers[..]))))
            .unwrap();
    assert_eq!(result.len(), 1);
    let sender = caller(2);
    let mut reply = pin!(service.reply(Pool::Public, &sender, 8, |_| pending()));
    assert!(reply.as_mut().poll(&mut cx).is_pending());
    service.withdraw();
    assert!(matches!(
        block_on_ready(reply),
        Err(TransportError::Cancelled)
    ));
    assert!(!host.is_shut_down());
    assert!(!cancel.is_cancelled());
    assert_eq!(net.clock.pending_timers(), 0);
}

#[test]
fn denied_private_outsiders_do_not_consume_rate_limit_or_turn_into_overload() {
    let net = TestNet::new();
    let host = host(&net, 1, 0);
    let mut gate = Gate::new(&[5]);
    gate.denied.extend([id(1), id(2)]);
    let pool = Pool::Private(7);
    let service = host
        .introducer(
            Restrictions {
                invitation: Some(pool),
                ..PUBLIC
            },
            INCOMING,
            Arc::new(gate),
        )
        .unwrap();
    for peer in [1, 1, 1, 2, 2, 2] {
        let result = block_on_ready(service.reply(pool, &member(peer), 1, |_| async {
            panic!("denied outsider reached the volunteer list")
        }));
        assert!(matches!(result, Err(TransportError::Rejected)));
    }
    let allowed = [in_pool(5, pool)];
    let result =
        block_on_ready(service.reply(pool, &member(3), 1, |_| ready(Ok(&allowed[..])))).unwrap();
    assert_eq!(result.len(), 1);
    assert_eq!(result[0].peer, id(5));
}
