#![cfg(feature = "membership-trial")]

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::pin::{Pin, pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use collective_fs::EntityError;
use collective_fs::draft::directory::Directory;
use collective_fs::draft::link::PublicLink;
use collective_fs::draft::membership::{
    Catalog, Error, Limits, Output, PeerError, Policy, Receipt, Request, Source, Verified,
};
use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_object::{Cid, FormatPolicy, ObjectError, ObjectRef};
use collective_runtime::{BoxFuture, CancellationToken, Clock, DurationNs, ManualClock};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;

fn poll<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

fn ready<F: Future>(future: F) -> F::Output {
    let Poll::Ready(result) = poll(pin!(future)) else {
        panic!("unexpected wait");
    };
    result
}

#[derive(Default)]
struct Network {
    clock: ManualClock,
    tor_only: AtomicBool,
    bytes: BTreeMap<(SocketAddr, Cid), Arc<[u8]>>,
    stall: Option<(Cid, CancellationToken)>,
    calls: Mutex<Vec<(SocketAddr, Cid)>>,
}

impl Source for Network {
    fn policy(&self) -> Policy {
        if self.tor_only.load(Ordering::Relaxed) {
            Policy::TorOnly
        } else {
            Policy::DirectLoopback
        }
    }

    fn clock(&self) -> &dyn Clock {
        &self.clock
    }

    fn fetch<'a>(
        &'a self,
        peer: SocketAddr,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<Arc<[u8]>, PeerError>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push((peer, cid.clone()));
            if let Some((blocked, gate)) = &self.stall
                && blocked == cid
            {
                gate.cancelled().await;
            }
            self.bytes
                .get(&(peer, cid.clone()))
                .cloned()
                .ok_or(PeerError::Unreachable)
        })
    }
}

impl Network {
    fn snapshot(&mut self, port: u16, name: &str, files: &[(&str, &[u8])]) -> PublicLink {
        let peer = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
        let entries: Vec<_> = files
            .iter()
            .map(|&(path, bytes)| SnapshotEntry::File { path, bytes })
            .collect();
        let limits = SnapshotLimits {
            max_entries: 64,
            max_content_bytes: 1 << 20,
        };
        let (root, objects) = build_snapshot(&entries, limits, DRAFT)
            .unwrap()
            .into_parts();
        for object in objects {
            let (cid, raw) = object.into_parts();
            self.bytes.insert((peer, cid), raw.into());
        }
        PublicLink::new(root.cid().clone(), name, peer).unwrap()
    }

    fn child(&self, link: &PublicLink, name: &str) -> Cid {
        let reference = ObjectRef::public(link.root().clone());
        let raw = &self.bytes[&(link.peer(), link.root().clone())];
        let directory = Directory::decode(&reference, raw, DRAFT).unwrap();
        directory.lookup(name).unwrap().unwrap().child.cid().clone()
    }

    fn take(&self) -> Vec<(SocketAddr, Cid)> {
        std::mem::take(&mut self.calls.lock().unwrap())
    }

    fn join(&self, catalog: &Catalog, link: &PublicLink) -> Receipt {
        ready(catalog.prepare(self, link, None))
            .unwrap()
            .commit()
            .unwrap()
    }

    fn read(&self, catalog: &Catalog, alias: &str, path: &str) -> Result<Verified, Error> {
        ready(catalog.select(self, alias, Request::Open(path))?.run())
    }
}

fn file(read: Verified) -> Vec<u8> {
    let Output::File(bytes) = read.output else {
        panic!("not a file");
    };
    bytes
}

#[test]
fn ninth_edition_keeps_its_own_source_and_a_rename_cannot_redirect_a_selection() {
    let catalog = Catalog::new(Limits::default()).unwrap();
    let mut net = Network::default();
    let label = "T".repeat(32);
    let links: Vec<_> = (1..=10)
        .map(|n| {
            let name = if n == 1 {
                label.clone()
            } else {
                label.to_ascii_lowercase()
            };
            net.snapshot(1000 + n, &name, &[("page", &n.to_be_bytes())])
        })
        .collect();
    for (i, link) in links.iter().enumerate() {
        let joined = net.join(&catalog, link);
        assert_eq!(catalog.status().joined, i + 1);
        assert_eq!(joined.root, *link.root());
        assert!(link.allows_alias(&joined.alias, i + 1));
        assert_eq!(net.take(), [(link.peer(), link.root().clone())]);
    }
    let ninth = format!("{}-9", "t".repeat(30));
    assert_eq!(catalog.detail(&ninth).unwrap().root, *links[8].root());
    assert_eq!(
        catalog.by_root(links[9].root()).unwrap().alias,
        format!("{}-10", "t".repeat(29))
    );
    assert!(catalog.detail(&label.to_ascii_lowercase()).is_none());
    let repeat = PublicLink::new(links[0].root().clone(), "elsewhere", links[1].peer()).unwrap();
    assert!(matches!(
        ready(catalog.prepare(&net, &repeat, Some(&ninth))),
        Err(Error::AliasTaken)
    ));
    let duplicate = ready(catalog.prepare(&net, &repeat, None)).unwrap();
    assert!(duplicate.receipt().already_joined);
    let queued = catalog.select(&net, &label, Request::Open("page")).unwrap();
    catalog.rename(&label, "old").unwrap();
    catalog.rename(&ninth, &label).unwrap();
    assert_eq!(duplicate.commit(), Err(Error::Changed));
    assert!(net.take().is_empty());
    let result = ready(queued.run()).unwrap();
    assert_eq!(result.root, *links[0].root());
    assert_eq!(file(result), [0, 1]);
    assert_eq!(
        net.take(),
        [(links[0].peer(), net.child(&links[0], "page"))]
    );
    assert_eq!(file(net.read(&catalog, &label, "page").unwrap()), [0, 9]);
    let freed = format!("{}-2", "t".repeat(30));
    ready(catalog.leave(&freed)).unwrap();
    assert_eq!(net.join(&catalog, &links[1]).alias, freed);
}

#[test]
fn full_catalog_still_recognizes_a_root_and_work_has_a_separate_limit() {
    let mut net = Network::default();
    let a = net.snapshot(1, "town", &[("page", b"a")]);
    let b = net.snapshot(2, "town", &[("page", b"b")]);
    let probe = Catalog::new(Limits::default()).unwrap();
    let proposal = ready(probe.prepare(&net, &a, None)).unwrap();
    let reserved = probe.status();
    drop(proposal);
    assert_eq!(probe.status().reserved_bytes, 0);
    let limit = reserved.catalog_bytes + reserved.reserved_bytes;
    let catalog = Catalog::new(Limits {
        catalog_bytes: limit,
        work_bytes: reserved.work_bytes,
        ..Limits::default()
    })
    .unwrap();
    let first = net.join(&catalog, &a);
    let before = catalog.status();
    net.take();
    assert!(matches!(
        ready(catalog.prepare(&net, &b, None)),
        Err(Error::CatalogFull)
    ));
    let repeat = PublicLink::new(a.root().clone(), "other", b.peer()).unwrap();
    assert_eq!(
        net.join(&catalog, &repeat),
        Receipt {
            already_joined: true,
            ..first
        }
    );
    assert!(matches!(
        net.read(&catalog, "town", "page"),
        Err(Error::Busy)
    ));
    assert_eq!(catalog.status().cache, before.cache);
    assert!(net.take().is_empty());
    assert!(catalog.by_root(b.root()).is_none());
    ready(catalog.leave("town")).unwrap();
    assert_eq!(net.join(&catalog, &b).alias, "town");
    assert_eq!(catalog.status().work_bytes, 0);
}

#[test]
fn preparation_is_exclusive_and_cancellation_or_bad_bytes_do_not_publish_or_evict() {
    let mut net = Network::default();
    let a = net.snapshot(1, "town", &[("page", b"a")]);
    let b = net.snapshot(2, "music", &[("page", b"b")]);
    let c = net.snapshot(3, "book", &[("page", b"c")]);
    let not_directory = PublicLink::new(net.child(&b, "page"), "bad", b.peer()).unwrap();
    let gate = CancellationToken::new();
    net.stall = Some((b.root().clone(), gate.clone()));
    let catalog = Catalog::new(Limits {
        cache_bytes: net.bytes[&(a.peer(), a.root().clone())].len(),
        ..Limits::default()
    })
    .unwrap();
    net.join(&catalog, &a);
    let before = catalog.status().cache;
    let mut preparing = Box::pin(catalog.prepare(&net, &b, None));
    assert!(poll(preparing.as_mut()).is_pending());
    assert!(catalog.status().joining);
    assert_eq!(catalog.status().in_flight, 1);
    assert!(catalog.detail("music").is_none());
    assert_eq!(catalog.rename("town", "MUSIC"), Err(Error::Busy));
    assert!(matches!(
        ready(catalog.prepare(&net, &c, None)),
        Err(Error::Busy)
    ));
    assert!(net.join(&catalog, &a).already_joined);
    drop(preparing);
    assert_eq!(net.clock.pending_timers(), 0);
    gate.cancel();
    let proposal = ready(catalog.prepare(&net, &b, None)).unwrap();
    assert_eq!(proposal.receipt().alias, "music");
    drop(proposal);
    assert!(matches!(
        ready(catalog.prepare(&net, &not_directory, None)),
        Err(Error::Entity { .. })
    ));
    net.bytes.insert(
        (b.peer(), b.root().clone()),
        Arc::from(b"not the root".as_slice()),
    );
    assert!(matches!(
        ready(catalog.prepare(&net, &b, None)),
        Err(Error::Entity {
            source: EntityError::Object(ObjectError::CidMismatch { .. }),
            ..
        })
    ));
    let after = catalog.status();
    assert_eq!(after.cache, before);
    assert_eq!(
        (
            after.joined,
            after.joining,
            after.in_flight,
            after.work_bytes,
            after.reserved_bytes
        ),
        (1, false, 0, 0, 0)
    );
    assert!(catalog.by_root(b.root()).is_none());
    assert!(catalog.detail("town").unwrap().root_cached);
    net.join(&catalog, &c);
    assert!(!catalog.detail("town").unwrap().root_cached);
}

#[test]
fn reads_and_delivery_drain_before_reuse_and_a_late_result_cannot_change_the_new_join() {
    let mut net = Network::default();
    let old = net.snapshot(1, "town", &[("page", b"old")]);
    let other = net.snapshot(2, "music", &[("page", b"other")]);
    let new = net.snapshot(3, "town", &[("page", b"new")]);
    let page = net.child(&old, "page");
    let gate = CancellationToken::new();
    net.stall = Some((page.clone(), gate.clone()));
    let catalog = Catalog::new(Limits::default()).unwrap();
    let original = net.join(&catalog, &old);
    net.join(&catalog, &other);
    let old_receipt = ready(catalog.prepare(&net, &old, None)).unwrap();
    let select = |alias| catalog.select(&net, alias, Request::Open("page")).unwrap();
    let queued = select("town");
    let mut reading = Box::pin(select("town").run());
    assert!(poll(reading.as_mut()).is_pending());
    let mut delivery = Box::pin(select("music").deliver(|verified| {
        assert_eq!(file(verified), b"other");
        std::future::pending::<()>()
    }));
    assert!(poll(delivery.as_mut()).is_pending());
    let pending = ready(catalog.prepare(&net, &new, None)).unwrap();
    assert_eq!(catalog.status().work_bytes, Limits::default().work_bytes);
    assert!(matches!(
        net.read(&catalog, "town", "page"),
        Err(Error::Busy)
    ));
    drop(pending);
    let mut leave = Box::pin(catalog.leave("town"));
    assert!(poll(leave.as_mut()).is_pending());
    let busy = catalog.status();
    assert_eq!(
        (busy.joined, busy.leaving, busy.reads, busy.cache.pins),
        (1, 1, 2, 1)
    );
    assert!(catalog.detail("town").is_none());
    assert!(matches!(
        ready(catalog.prepare(&net, &old, None)),
        Err(Error::Busy)
    ));
    assert!(matches!(
        ready(catalog.prepare(&net, &new, Some("Town"))),
        Err(Error::AliasTaken)
    ));
    assert!(matches!(ready(reading), Err(Error::Cancelled)));
    ready(leave).unwrap();
    let replacement = net.join(&catalog, &new);
    assert_eq!(replacement.alias, "town");
    assert_ne!(replacement.generation, original.generation);
    assert_eq!(old_receipt.commit(), Err(Error::Changed));
    gate.cancel();
    net.take();
    assert!(matches!(ready(queued.run()), Err(Error::Cancelled)));
    assert!(net.take().is_empty());
    assert!(!catalog.cached(&page));
    assert_eq!(file(net.read(&catalog, "town", "page").unwrap()), b"new");
    assert_eq!(catalog.detail("music").unwrap().reads, 1);
    let mut leave = Box::pin(catalog.leave("music"));
    assert!(poll(leave.as_mut()).is_pending());
    drop(leave);
    assert_eq!(ready(delivery), Err(Error::Cancelled));
    let idle = catalog.status();
    assert_eq!(
        (
            idle.reads,
            idle.leaving,
            idle.in_flight,
            idle.cache.pins,
            idle.work_bytes
        ),
        (0, 0, 0, 0, 0)
    );
    assert_eq!(idle.joined, 1);
    assert_eq!(net.clock.pending_timers(), 0);
}

#[test]
fn an_in_use_root_prevents_eviction_and_unfit_reads_finish_uncached() {
    let mut net = Network::default();
    let a = net.snapshot(1, "town", &[("page", &[42; 512])]);
    let b = net.snapshot(2, "music", &[("page", b"other")]);
    let page = net.child(&a, "page");
    let gate = CancellationToken::new();
    net.stall = Some((page.clone(), gate.clone()));
    let catalog = Catalog::new(Limits {
        cache_bytes: net.bytes[&(a.peer(), a.root().clone())].len(),
        ..Limits::default()
    })
    .unwrap();
    net.join(&catalog, &a);
    let mut read = Box::pin(
        catalog
            .select(&net, "town", Request::Open("page"))
            .unwrap()
            .run(),
    );
    assert!(poll(read.as_mut()).is_pending());
    assert_eq!(catalog.evict(a.root()), Err(Error::Busy));
    let proposal = ready(catalog.prepare(&net, &b, None)).unwrap();
    assert_eq!(proposal.commit(), Err(Error::Busy));
    assert_eq!(catalog.status().cache.evictions, 0);
    assert!(catalog.detail("music").is_none());
    gate.cancel();
    assert_eq!(file(ready(read).unwrap()), [42; 512]);
    assert!(!catalog.cached(&page));
    assert_eq!(catalog.status().cache.bypasses, 1);
    net.join(&catalog, &b);
    assert_eq!(catalog.status().cache.evictions, 1);
    assert_eq!(catalog.detail("town").unwrap().cached_bytes, 0);
}

#[test]
fn shared_claims_overlap_but_evicted_roots_refetch_only_on_the_original_route() {
    let mut net = Network::default();
    let a = net.snapshot(1, "town", &[("shared", b"same"), ("page", b"a")]);
    let b = net.snapshot(2, "music", &[("shared", b"same"), ("page", b"b")]);
    let c = net.snapshot(3, "third", &[("shared", b"same"), ("page", b"c")]);
    let shared = net.child(&a, "shared");
    let key = (a.peer(), a.root().clone());
    let root_bytes = net.bytes[&key].len();
    let file_bytes = net.bytes[&(a.peer(), shared.clone())].len();
    let cache_bytes = 2 * root_bytes + file_bytes;
    let catalog = Catalog::new(Limits {
        cache_bytes,
        ..Limits::default()
    })
    .unwrap();
    net.join(&catalog, &a);
    net.join(&catalog, &b);
    net.take();
    for name in ["town", "music"] {
        assert_eq!(file(net.read(&catalog, name, "shared").unwrap()), b"same");
        assert_eq!(
            catalog.detail(name).unwrap().cached_bytes,
            root_bytes + file_bytes
        );
    }
    assert_eq!(net.take(), [(a.peer(), shared.clone())]);
    assert_eq!(catalog.evict(&shared), Ok(true));
    assert_eq!(catalog.evict(&shared), Ok(false));
    for name in ["town", "music"] {
        assert_eq!(catalog.detail(name).unwrap().cached_bytes, root_bytes);
        assert_eq!(file(net.read(&catalog, name, "shared").unwrap()), b"same");
    }
    assert_eq!(net.take(), [(a.peer(), shared.clone())]);
    let full = catalog.status().cache;
    assert_eq!(
        (full.objects, full.claims, full.raw_bytes),
        (3, 4, cache_bytes)
    );
    net.join(&catalog, &c);
    let cold = catalog.detail("town").unwrap();
    assert!(!cold.root_cached);
    assert_eq!(cold.cached_bytes, file_bytes);
    let raw = net.bytes.remove(&key).unwrap();
    net.bytes.insert((b.peer(), a.root().clone()), raw.clone());
    net.take();
    let alternate = PublicLink::new(a.root().clone(), "different", b.peer()).unwrap();
    assert!(net.join(&catalog, &alternate).already_joined);
    assert!(matches!(
        net.read(&catalog, "town", "shared"),
        Err(Error::Peer {
            source: PeerError::Unreachable,
            ..
        })
    ));
    assert_eq!(net.take(), std::slice::from_ref(&key));
    assert_eq!(catalog.detail("town").unwrap(), cold);
    net.bytes.insert(key.clone(), raw);
    assert_eq!(file(net.read(&catalog, "town", "shared").unwrap()), b"same");
    assert_eq!(net.take(), [key]);
    ready(catalog.leave("town")).unwrap();
    assert!(catalog.cached(&shared));
    assert_eq!(catalog.detail("music").unwrap().cached_bytes, file_bytes);
    ready(catalog.leave("music")).unwrap();
    assert!(!catalog.cached(&shared));
    assert_eq!(catalog.status().cache.raw_bytes, root_bytes);
    ready(catalog.leave("third")).unwrap();
    let empty = catalog.status().cache;
    assert_eq!((empty.objects, empty.raw_bytes, empty.claims), (0, 0, 0));
}

#[test]
fn a_shared_hit_must_fit_a_sparse_claim_even_with_spare_raw_bytes() {
    let mut net = Network::default();
    let parent = net.snapshot(1, "town", &[("library/page", b"nested")]);
    let child = PublicLink::new(net.child(&parent, "library"), "books", parent.peer()).unwrap();
    let fill = |catalog: &Catalog| {
        net.join(catalog, &parent);
        let listing = catalog
            .select(&net, "town", Request::List("library"))
            .unwrap();
        assert!(matches!(
            ready(listing.run()).unwrap().output,
            Output::Directory(_)
        ));
    };
    let probe = Catalog::new(Limits::default()).unwrap();
    fill(&probe);
    let catalog = Catalog::new(Limits {
        bookkeeping_bytes: probe.status().cache.peak_bookkeeping_bytes,
        ..Limits::default()
    })
    .unwrap();
    fill(&catalog);
    net.take();
    assert_eq!(
        ready(catalog.prepare(&net, &child, None)).unwrap().commit(),
        Err(Error::Busy)
    );
    let held = catalog.status().cache;
    assert_eq!((held.objects, held.claims, held.evictions), (2, 2, 0));
    assert!(catalog.detail("books").is_none());
    net.join(&probe, &child);
    assert!(net.take().is_empty());
    assert_eq!(probe.status().cache.claims, 3);
}

#[test]
fn evicting_a_shared_object_retires_every_claim_and_corrupt_refills_never_reach_delivery() {
    let mut net = Network::default();
    let tree = net.snapshot(1, "town", &[("library/page", b"nested")]);
    let root = net.child(&tree, "library");
    let child = PublicLink::new(root.clone(), "books", tree.peer()).unwrap();
    let third = net.snapshot(2, "third", &[("page", b"other")]);
    let key = (tree.peer(), root.clone());
    let tree_bytes = net.bytes[&(tree.peer(), tree.root().clone())].len();
    let catalog = Catalog::new(Limits {
        cache_bytes: tree_bytes + net.bytes[&key].len(),
        ..Limits::default()
    })
    .unwrap();
    net.join(&catalog, &tree);
    let list = |path| {
        ready(
            catalog
                .select(&net, "town", Request::List(path))
                .unwrap()
                .run(),
        )
        .unwrap()
    };
    list("library");
    net.join(&catalog, &child);
    assert_eq!(catalog.status().cache.claims, 3);
    list("");
    net.join(&catalog, &third);
    assert_eq!(catalog.status().cache.claims, 2);
    assert_eq!(catalog.detail("town").unwrap().cached_bytes, tree_bytes);
    assert_eq!(catalog.detail("books").unwrap().cached_bytes, 0);

    net.bytes
        .insert(key.clone(), Arc::from(b"wrong".as_slice()));
    net.take();
    let read = catalog
        .select(&net, "town", Request::Open("library/page"))
        .unwrap();
    assert!(matches!(
        ready(read.deliver(async |_| panic!("delivered corrupt result"))),
        Err(Error::Entity {
            source: EntityError::Object(ObjectError::CidMismatch { .. }),
            ..
        })
    ));
    assert_eq!(net.take(), [key]);
    assert!(!catalog.cached(&root));
    assert_eq!(catalog.status().work_bytes, 0);
    assert_eq!(catalog.status().cache.pins, 0);
}

#[test]
fn policy_and_path_fail_before_contact_and_a_timeout_releases_the_read() {
    let mut net = Network::default();
    let link = net.snapshot(1, "town", &[("music/page", b"band")]);
    let other = net.snapshot(2, "music", &[("page", b"waltz")]);
    let music = net.child(&link, "music");
    net.stall = Some((music, CancellationToken::new()));
    let catalog = Catalog::new(Limits::default()).unwrap();
    net.join(&catalog, &link);
    net.join(&catalog, &other);
    net.take();
    let queued = catalog
        .select(&net, "town", Request::Open("music/page"))
        .unwrap();
    net.tor_only.store(true, Ordering::Relaxed);
    assert!(matches!(ready(queued.run()), Err(Error::Policy)));
    assert!(matches!(
        ready(catalog.prepare(&net, &link, None)),
        Err(Error::Policy)
    ));
    net.tor_only.store(false, Ordering::Relaxed);
    assert!(matches!(
        net.read(&catalog, "town", "music/../page"),
        Err(Error::InvalidPath)
    ));
    assert!(matches!(
        net.read(&catalog, "town", "page"),
        Err(Error::NameAbsent { .. })
    ));
    assert!(net.take().is_empty());
    let mut run = Box::pin(
        catalog
            .select(&net, "town", Request::Open("music/page"))
            .unwrap()
            .run(),
    );
    assert!(poll(run.as_mut()).is_pending());
    net.clock.advance(DurationNs::from_secs(1));
    assert!(matches!(ready(run), Err(Error::TimedOut)));
    assert_eq!(catalog.status().work_bytes, 0);
    assert_eq!(catalog.status().cache.pins, 0);
    assert_eq!(net.take(), [(link.peer(), net.child(&link, "music"))]);
    assert_eq!(file(net.read(&catalog, "music", "page").unwrap()), b"waltz");
}

#[test]
fn ten_thousand_verified_bindings_support_indexed_queries_and_revision_checked_pages_offline() {
    let mut net = Network::default();
    let catalog = Catalog::new(Limits::default()).unwrap();
    for i in 0..10_000_u32 {
        let link = net.snapshot(1, &format!("book-{i:04}"), &[("p", &i.to_be_bytes())]);
        net.join(&catalog, &link);
    }
    let before = catalog.status();
    assert_eq!(
        (before.joined, before.peer_requests, before.cache.claims),
        (10_000, 10_000, 10_000)
    );
    assert_eq!(
        (before.in_flight, before.work_bytes, before.reads),
        (0, 0, 0)
    );
    let example = catalog.detail("book-9876").unwrap();
    assert_eq!(catalog.by_root(&example.root).unwrap(), example);
    assert!(catalog.detail("Book-9876").is_none());
    assert!(
        catalog
            .by_root(&Cid::from_draft_sha256(b"absent"))
            .is_none()
    );
    let after = catalog.status();
    let two_searches = 2 * (before.joined.ilog2() as u64 + 2);
    assert!((1..=two_searches).contains(&(after.alias_comparisons - before.alias_comparisons)));
    assert!((1..=two_searches).contains(&(after.root_comparisons - before.root_comparisons)));
    let mut cursor = catalog.aliases(Some("book-9")).unwrap();
    let mut count = 0;
    while let Some(page) = cursor.next_page().unwrap() {
        assert_eq!(page.len(), (1000 - count).min(128));
        for alias in page {
            assert_eq!(alias, format!("book-{}", 9000 + count));
            count += 1;
        }
    }
    assert_eq!(count, 1000);
    let mut cursor = catalog.aliases(Some("book-987")).unwrap();
    assert_eq!(cursor.next_page().unwrap().unwrap().len(), 10);
    catalog.rename("book-0000", "start").unwrap();
    assert_eq!(cursor.next_page(), Err(Error::Changed));
    net.clock.advance(DurationNs::from_secs(60));
    assert_eq!(catalog.status().peer_requests, before.peer_requests);
    assert_eq!(net.clock.pending_timers(), 0);
}
