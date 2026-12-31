//! ADR 0021 I6. One-machine conformance only, never a reachability trial.

#[path = "../scoped_tls/binding.rs"]
mod binding;
mod conformance;
mod edge;
#[path = "../scoped_tls/fixture.rs"]
mod fixture;
mod harness;
#[path = "../scoped_tls/tls.rs"]
mod tls;

use std::time::Duration;

use collective_runtime::DurationNs;
use collective_transport::{
    ClientRole, ContactError, ContactScope, ContactTimeNs, PeerTransport, ServingRole,
    SessionQuery, TransportError,
};
use tokio::time::timeout;

use TransportError::{Cancelled, Rejected, Unreachable};
use conformance::{Case, read, succeeds};
use edge::Branch;
use fixture::{contacts, credential, replay, windows};
use harness::Harness;

// Real deadline for everything including TCP setup, expiry watches and joins.
// Advancing the injected contact clock must not affect this timeout.
async fn bounded(case: impl Future<Output = ()>) {
    timeout(Duration::from_secs(15), case)
        .await
        .expect("loopback case timed out");
}

#[tokio::test]
async fn reuse_then_move_and_revise_at_the_same_address_without_disturbing_another_reader() {
    bounded(async {
        let h = Harness::new();
        let cedar = Branch::new(&h.clock, b"cedar", b"books", true);
        let a = cedar.bind().await;
        let b = cedar.bind().await;
        let pine = Branch::new(&h.clock, b"pine", b"atlas", false);
        let other = pine.bind().await;
        let first = a.contact(7);
        let moved = b.contact(8);
        let revised = b.contact(9);
        let control = other.contact(1);
        assert!(first.endpoints[0].descriptor != moved.endpoints[0].descriptor);
        assert!(first.endpoints[0].adapter_id != moved.endpoints[0].adapter_id);
        assert!(moved.endpoints == revised.endpoints);
        let mut table = contacts(vec![
            first.clone(),
            moved.clone(),
            revised.clone(),
            control.clone(),
        ]);
        let untouched = h.install(&mut table, &other, &control);
        let anonymous = h.exchange(&untouched).await.unwrap();
        other.evidence.check(Case::AnonymousRead);

        let mut path = h.install(&mut table, &a, &first);
        let mut live = h.exchange(&path).await.unwrap();
        a.evidence.check(Case::NamedRead);
        let query = SessionQuery {
            scope: ContactScope::PublicDirect,
            peer: &first.subject.peer_id,
            collection: b"books",
            role: ClientRole::Reader,
        };
        succeeds(&live.session.scoped_session(query).unwrap()).await;
        a.evidence.check(Case::Reuse);

        for (old, new, step) in [
            (&first, &moved, Case::Moved),
            (&moved, &revised, Case::SameAddress),
        ] {
            let next = h.install(&mut table, &b, new);
            assert!(next.route.peer() == path.route.peer());
            assert!(!path.route.is_current());
            assert_eq!(
                table.update(&old.subject, old.clone(), b"fixture", h.now()),
                Err(ContactError::OlderRevision)
            );
            let stale = live.retired().await;
            assert_eq!(
                h.open(&path, &path.site.reader).await.err(),
                Some(Cancelled)
            );
            path.site.evidence.check(Case::StaleRoute);

            live = h.exchange(&next).await.unwrap();
            b.evidence.check(step);
            assert_eq!(read(&stale).await.err(), Some(Cancelled));
            path.site.evidence.check(Case::StaleHandle);
            succeeds(&anonymous.session).await;
            other.evidence.check(Case::UnaffectedReader);
            path = next;
        }
        live.close().await;
        anonymous.close().await;
        h.finish().await;
    })
    .await;
}

#[tokio::test]
async fn a_valid_tls_service_cannot_substitute_a_serving_key_or_a_stale_contact() {
    bounded(async {
        let h = Harness::new();
        let branch = Branch::new(&h.clock, b"cedar", b"books", true);
        let mut site = branch.bind().await;
        let current = site.contact(8);
        let old = site.contact(7);
        let bodies = vec![old.clone(), current.clone()];
        let mut table = contacts(bodies.clone());
        let mut behind = contacts(bodies);
        let original = site.sign.clone();
        site.sign = credential(site.tls.valid_until).1;
        let path = h.install(&mut table, &site, &old);
        assert_eq!(h.exchange(&path).await.err(), Some((Rejected, Unreachable)));
        site.evidence.check(Case::SubstitutedPeer);

        site.sign = original;
        let stale = h.install(&mut behind, &site, &old);
        let mut path = h.install(&mut table, &site, &current);
        path.listener = stale.listener;
        assert_eq!(h.exchange(&path).await.err(), Some((Rejected, Unreachable)));
        site.evidence.check(Case::StaleProof);
        h.finish().await;
    })
    .await;
}

#[tokio::test]
async fn the_trusted_service_must_present_the_adapter_key_in_the_contact() {
    bounded(async {
        let h = Harness::new();
        let branch = Branch::new(&h.clock, b"cedar", b"books", true);
        let site = branch.bind().await;
        let other = branch.bind().await;
        let mut body = site.contact(7);
        body.endpoints[0].adapter_id = other.tls.endpoint.adapter_id.clone();
        let mut table = contacts(vec![body.clone()]);
        let path = h.install(&mut table, &site, &body);
        let (result, ()) = tokio::join!(h.open(&path, &site.reader), site.withhold_proof(|| ()));
        assert_eq!(result.err(), Some(Rejected));
        site.evidence.check(Case::SubstitutedAdapter);
        h.finish().await;
    })
    .await;
}

#[tokio::test]
async fn proofs_are_not_portable_to_a_fresh_connection_in_either_direction() {
    bounded(async {
        for server in [true, false] {
            let h = Harness::new();
            let branch = Branch::new(&h.clock, b"cedar", b"books", true);
            let mut site = branch.bind().await;
            if server {
                site.sign = replay(site.sign);
            } else {
                site.client.sign = site.client.sign.map(replay);
            }
            let body = site.contact(7);
            let mut table = contacts(vec![body.clone()]);
            let path = h.install(&mut table, &site, &body);
            let live = h.exchange(&path).await.unwrap();
            live.close().await;
            site.evidence.check(Case::NamedRead);
            let errors = h.exchange(&path).await.err().expect("proof accepted twice");
            if server {
                assert_eq!(errors, (Rejected, Unreachable));
                site.evidence.check(Case::ServerReplay);
            } else {
                assert_eq!(errors, (Unreachable, Rejected));
                site.evidence.check(Case::CallerReplay);
            }
            h.finish().await;
        }
    })
    .await;
}

#[tokio::test]
async fn a_different_scope_or_role_cannot_dial_or_borrow_a_reader_connection() {
    bounded(async {
        let h = Harness::new();
        let mut branch = Branch::new(&h.clock, b"cedar", b"books", true);
        let site = branch.bind().await;
        let body = site.contact(7);
        let mut table = contacts(vec![body.clone()]);
        let path = h.install(&mut table, &site, &body);
        let publisher = branch.windows.publication(b"books", &body.subject);
        assert_eq!(h.open(&path, &publisher).await.err(), Some(Rejected));
        let mut independent = windows(h.clock.clone());
        for (scope, role) in [
            (ContactScope::Private(1), ServingRole::Server),
            (ContactScope::PublicTorOnly, ServingRole::Server),
            (ContactScope::PublicDirect, ServingRole::BlindHelper),
        ] {
            let mut wrong = body.subject.clone();
            wrong.scope = scope;
            wrong.role = role;
            assert_eq!(
                table.update(&wrong, body.clone(), b"fixture", h.now()),
                Err(ContactError::WrongSubject)
            );
            let wrong_window = independent.reader(b"books", &wrong);
            assert_eq!(h.open(&path, &wrong_window).await.err(), Some(Rejected));
        }
        site.evidence.check(Case::WrongScopeOrRole);
        let live = h.exchange(&path).await.unwrap();
        site.evidence.check(Case::NamedRead);
        let reader = SessionQuery {
            scope: ContactScope::PublicDirect,
            peer: &body.subject.peer_id,
            collection: b"books",
            role: ClientRole::Reader,
        };
        for wrong in [
            SessionQuery {
                scope: ContactScope::Private(1),
                ..reader
            },
            SessionQuery {
                scope: ContactScope::PublicTorOnly,
                ..reader
            },
            SessionQuery {
                role: ClientRole::Publisher,
                ..reader
            },
            SessionQuery {
                collection: b"atlas",
                ..reader
            },
        ] {
            assert!(live.session.scoped_session(wrong).is_none());
        }
        site.evidence.check(Case::WrongCheckout);
        succeeds(&live.session.scoped_session(reader).unwrap()).await;
        site.evidence.check(Case::Reuse);
        live.close().await;
        h.finish().await;
    })
    .await;
}

#[tokio::test]
async fn withdrawal_and_contact_expiry_close_an_idle_connection_before_reuse() {
    bounded(async {
        for withdraw in [true, false] {
            let h = Harness::new();
            let branch = Branch::new(&h.clock, b"cedar", b"books", true);
            let site = branch.bind().await;
            let mut body = site.contact(7);
            let lifetime = DurationNs::from_secs(2);
            body.expires_at = ContactTimeNs(lifetime.as_nanos());
            let mut table = contacts(vec![body.clone()]);
            let path = h.install(&mut table, &site, &body);
            let live = h.exchange(&path).await.unwrap();
            site.evidence.check(Case::NamedRead);
            succeeds(&live.session).await;
            site.evidence.check(Case::Reuse);
            let (step, error) = if withdraw {
                path.listener.withdraw();
                assert_eq!(path.listener.validity().check(), Err(Cancelled));
                assert!(path.route.is_current());
                // The reader has also learned the withdrawal, not inferred
                // it from EOF or an unreachable address.
                table.evict_addresses(&body.subject);
                (Case::Withdrawn, ContactError::FreshEvidenceRequired)
            } else {
                h.clock.advance(lifetime);
                (Case::Expired, ContactError::Expired)
            };
            live.retired().await;
            assert_eq!(h.open(&path, &site.reader).await.err(), Some(Cancelled));
            assert_eq!(table.resolve(&body.subject, h.now()).err(), Some(error));
            site.evidence.check(step);
            h.finish().await;
        }
    })
    .await;
}

#[tokio::test]
async fn moving_while_the_dial_waits_for_proof_releases_the_only_peer_slot() {
    bounded(async {
        let h = Harness::new();
        let branch = Branch::new(&h.clock, b"cedar", b"books", true);
        let a = branch.bind().await;
        let b = branch.bind().await;
        let first = a.contact(7);
        let moved = b.contact(8);
        let mut table = contacts(vec![first.clone(), moved.clone()]);
        let path = h.install(&mut table, &a, &first);
        let (result, next) = tokio::join!(
            h.open(&path, &a.reader),
            a.withhold_proof(|| h.install(&mut table, &b, &moved)),
        );
        assert_eq!(result.err(), Some(Cancelled));
        a.evidence.check(Case::MoveDuringDial);
        let live = h.exchange(&next).await.unwrap();
        b.evidence.check(Case::Moved);
        live.close().await;
        h.finish().await;
    })
    .await;
}
