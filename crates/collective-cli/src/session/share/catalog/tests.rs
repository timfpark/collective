use std::time::Duration;

use collective_fs::draft::file::MAX_DATA_BYTES;
use collective_host::{
    GetObjectRequest, OP_ANNOUNCE_ROOT, OP_GET_OBJECT, OP_HAS_OBJECT, OP_LIST_ROOTS,
};
use collective_object::{
    Commit, CommitBounds, CompressionCodec, FormatPolicy, ObjectBounds, WriteEncryption,
    encode_commit_object,
};
use collective_transport::{Bytes, PeerContext, PeerHandler, RequestReply, TransportKind};
use futures_util::FutureExt;
use tokio::task::spawn_blocking;
use tokio::time::timeout;

use super::*;
use crate::import::{Entries, build};
use crate::session::{cache::Cache, tests::Peer};

fn files(items: &[(&str, &[u8])]) -> Entries {
    items
        .iter()
        .map(|(name, bytes)| (name.to_string(), Some(bytes.to_vec())))
        .collect()
}

fn tree(entries: &Entries) -> Tree {
    Tree::verify(build(entries).unwrap(), entries).unwrap()
}

fn prepare<'a>(catalog: &'a Catalog, name: &str, entries: &Entries) -> (Reservation<'a>, Consent) {
    let slot = catalog.reserve(name).unwrap();
    let tree = tree(entries);
    let review = Review {
        id: slot.work.id,
        name: name.into(),
        root: tree.root().clone(),
    };
    slot.stage(&review, tree).unwrap();
    (slot, Consent(review))
}

async fn offer(catalog: &Catalog, name: &str, entries: &Entries) -> (OfferId, Arc<peer::Grant>) {
    let (slot, consent) = prepare(catalog, name, entries);
    let id = slot.work.id;
    let grant = slot
        .activate(consent, LoopbackTcpListener::bind)
        .await
        .unwrap();
    (id, grant)
}

fn usage(catalog: &Catalog) -> Usage {
    catalog.table.lock().unwrap().usage().unwrap()
}

#[tokio::test]
async fn each_socket_sees_only_its_verified_tree_even_on_reuse() {
    let catalog = Catalog::new().unwrap();
    let blog = files(&[("banner", b"same"), ("post", b"text")]);
    let photos = files(&[("cover", b"same"), ("trip", b"image")]);
    let snapshot = build(&blog).unwrap();
    let other = build(&photos).unwrap();
    let banner = snapshot.objects()[0].clone();
    let post = snapshot.objects()[1].clone();
    let trip = other.objects()[1].clone();
    let (a, first) = offer(&catalog, "blog", &blog).await;
    let (b, second) = offer(&catalog, "photos", &photos).await;
    let expected = first.encoded_bytes() + second.encoded_bytes() - banner.raw_bytes().len() as u64;
    assert_eq!(usage(&catalog).stored, expected);
    let shared_bytes = {
        let table = catalog.table.lock().unwrap();
        let lookup = |i: usize| {
            table.entries[i]
                .tree
                .as_ref()
                .unwrap()
                .get(banner.cid())
                .unwrap()
        };
        assert!(Arc::ptr_eq(lookup(0), lookup(1)));
        Arc::downgrade(lookup(0))
    };
    let left = first.link.clone();
    let right = second.link.clone();
    assert_ne!(left.peer(), right.peer());
    drop((first, second));

    let mut parent = files(&[
        ("blog/banner", b"same"),
        ("blog/post", b"text"),
        ("sibling", b"private"),
    ]);
    parent.insert("blog".into(), None);
    let outside = build(&parent).unwrap();
    assert!(outside.objects().iter().any(|o| o.cid() == left.root()));
    let sibling = build(&files(&[("sibling", b"private")])).unwrap().objects()[0].clone();
    let commit = Commit::genesis(
        snapshot.root().clone(),
        None,
        "local note",
        None,
        &CommitBounds::DRAFT_DEFAULT,
    )
    .unwrap();
    let commit = encode_commit_object(
        &commit,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::DRAFT_DEFAULT,
        &CommitBounds::DRAFT_DEFAULT,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    let pending = build(&files(&[("post", b"next edit")])).unwrap();
    let cached = build(&files(&[("other", b"reader")])).unwrap();
    let cache = Cache::new(STORE_BYTES);
    let object = &cached.objects()[0];
    let pin = cache
        .admit(0, object.cid(), object.raw_bytes().into())
        .await
        .unwrap()
        .unwrap();
    let denied = [
        outside.root().cid(),
        sibling.cid(),
        commit.cid(),
        pending.objects()[0].cid(),
        object.cid(),
    ]
    .map(Clone::clone);

    let (left, stalled, right, survivor) = spawn_blocking(move || {
        for cid in denied {
            Peer::connect(&left).get(&cid, 404);
        }
        let mut reader = Peer::connect(&left);
        assert_eq!(reader.get(banner.cid(), 200), banner.raw_bytes());
        reader.get(trip.cid(), 404);
        let mut reader = Peer::connect(&right);
        assert_eq!(reader.get(trip.cid(), 200), trip.raw_bytes());
        reader.get(post.cid(), 404);
        let stalled = Peer::check_and_stall(&left, &snapshot);
        let mut survivor = Peer::connect(&right);
        assert_eq!(
            survivor.get(right.root(), 200),
            other.objects().last().unwrap().raw_bytes()
        );
        (left, stalled, right, survivor)
    })
    .await
    .unwrap();
    timeout(Duration::from_secs(2), catalog.withdraw(a, false))
        .await
        .unwrap()
        .unwrap();
    assert!(shared_bytes.upgrade().is_some());
    let (replacement, grant) = offer(&catalog, "blog", &blog).await;
    assert_ne!(a, replacement);
    assert_eq!(catalog.withdraw(a, false).await, Err(Rejection::Conflict));
    let fresh = grant.link.clone();
    drop(grant);
    let banner = build(&blog).unwrap().objects()[0].clone();
    spawn_blocking(move || {
        stalled.assert_disconnected();
        let mut survivor = survivor;
        assert_eq!(survivor.get(banner.cid(), 200), banner.raw_bytes());
        survivor.get(left.root(), 404);
        assert_eq!(fresh.root(), left.root());
        Peer::connect(&fresh).get(left.root(), 200);
        Peer::connect(&fresh).get(right.root(), 404);
    })
    .await
    .unwrap();
    catalog.withdraw(b, false).await.unwrap();
    assert!(shared_bytes.upgrade().is_some());
    catalog.withdraw(replacement, true).await.unwrap();
    assert!(shared_bytes.upgrade().is_none());
    assert_eq!(usage(&catalog).stored, 0);
    assert_eq!(cache.usage().await.total, object.raw_bytes().len() as u64);
    drop(pin);
    catalog.shutdown().await.unwrap();
}

#[tokio::test]
async fn preparation_and_drain_hold_the_name_and_never_transfer_consent() {
    let catalog = Catalog::new().unwrap();
    let entries = files(&[("page", b"old")]);
    let (id, grant) = offer(&catalog, "keep", &entries).await;
    let before = usage(&catalog);
    assert!(matches!(
        catalog.reserve("../name"),
        Err(Rejection::Malformed)
    ));
    assert!(matches!(catalog.reserve("KEEP"), Err(Rejection::Conflict)));
    let (slot, stale) = prepare(&catalog, "album", &entries);
    assert!(matches!(catalog.reserve("Album"), Err(Rejection::Conflict)));
    assert!(matches!(catalog.reserve("extra"), Err(Rejection::Busy)));
    assert_eq!(catalog.select(None), Err(Rejection::Conflict));
    assert_eq!(catalog.withdraw(id, true).await, Err(Rejection::Conflict));
    assert_eq!(catalog.select(Some("Album")), Err(Rejection::Conflict));
    assert_eq!(usage(&catalog).stored, before.stored);
    assert!(usage(&catalog).metadata > before.metadata);
    let worker = slot.work.clone();
    assert_eq!(catalog.select(Some("album")), Ok(Some(worker.id)));
    let cancel = catalog.withdraw(worker.id, false);
    assert!(cancel.now_or_never().is_none()); // lost acknowledgement
    assert!(worker.stop.is_cancelled());
    assert_eq!(catalog.select(Some("album")), Err(Rejection::Conflict));
    assert_eq!(catalog.select(None), Err(Rejection::Conflict));
    assert_eq!(catalog.status().unwrap().draining, 1);
    drop(slot);
    assert!(matches!(catalog.reserve("album"), Err(Rejection::Conflict)));
    assert!(matches!(catalog.reserve("extra"), Err(Rejection::Busy)));
    drop(worker);
    let (slot, _) = prepare(&catalog, "album", &entries);
    assert!(matches!(
        slot.activate(stale, async |_| panic!("stale approval bound"))
            .await,
        Err(Rejection::Conflict)
    ));
    let (slot, consent) = prepare(&catalog, "album", &entries);
    assert!(matches!(
        slot.activate(consent, async |_| Err(TransportError::Unreachable))
            .await,
        Err(Rejection::Failed)
    ));
    let (slot, consent) = prepare(&catalog, "album", &entries);
    let closing = slot.work.id;
    let race = slot
        .activate(consent, async |ip| {
            let listener = LoopbackTcpListener::bind(ip).await?;
            assert!(catalog.withdraw(closing, false).now_or_never().is_none());
            Ok(listener)
        })
        .await;
    assert!(matches!(race, Err(Rejection::Conflict)));
    assert_eq!(catalog.select(None), Ok(Some(id)));
    assert_eq!(usage(&catalog).metadata, before.metadata);
    assert_eq!(catalog.status().unwrap().active[0].link, grant.link);
    drop(grant);
    assert_eq!(catalog.shutdown().await.unwrap(), 1);
}

async fn read(grant: &peer::Grant, ctx: &PeerContext) -> Result<RequestReply, TransportError> {
    grant
        .handle_request_reply(
            ctx,
            OP_GET_OBJECT,
            GetObjectRequest::new(grant.link.root().clone()).encode(),
        )
        .await
}

#[tokio::test]
async fn only_live_gets_hold_read_capacity_until_delivery_or_cancellation() {
    let catalog = Catalog::new().unwrap();
    let ctx = PeerContext::new(TransportKind::DirectTcp, CancellationToken::new());
    let mut active = Vec::new();
    for name in ["a", "b", "c", "d"] {
        let (id, grant) = offer(&catalog, name, &Entries::new()).await;
        let request = GetObjectRequest::new(grant.link.root().clone()).encode();
        for op in [OP_HAS_OBJECT, OP_LIST_ROOTS, OP_ANNOUNCE_ROOT] {
            assert_eq!(
                grant.handle_request(&ctx, op, request.clone()).await,
                Err(TransportError::Rejected)
            );
        }
        assert!(matches!(
            grant.handle_stream(&ctx, OP_GET_OBJECT, request).await,
            Err(TransportError::Rejected)
        ));
        assert_eq!(
            grant
                .handle_request(&ctx, OP_GET_OBJECT, Bytes::new())
                .await,
            Err(TransportError::Rejected)
        );
        let tor = PeerContext::new(TransportKind::Tor, CancellationToken::new());
        assert!(matches!(
            read(&grant, &tor).await,
            Err(TransportError::Rejected)
        ));
        let replies = [
            read(&grant, &ctx).await.unwrap(),
            read(&grant, &ctx).await.unwrap(),
        ];
        assert!(matches!(
            read(&grant, &ctx).await,
            Err(TransportError::Overloaded)
        ));
        active.push((id, grant, replies));
    }
    assert!(matches!(
        catalog.reserve("fifth"),
        Err(Rejection::ShareLimit)
    ));
    let (id, grant, [first, late]) = active.pop().unwrap();
    let mut withdraw = Box::pin(catalog.withdraw(id, false));
    assert!(withdraw.as_mut().now_or_never().is_none());
    assert_eq!(first.check(), Err(TransportError::Cancelled));
    assert!(matches!(
        read(&grant, &ctx).await,
        Err(TransportError::Cancelled)
    ));
    drop((first, grant));
    tokio::task::yield_now().await;
    assert!(withdraw.as_mut().now_or_never().is_none());
    assert!(matches!(catalog.reserve("d"), Err(Rejection::Conflict)));
    assert_eq!(late.into_bytes(), Err(TransportError::Cancelled));
    timeout(Duration::from_secs(2), withdraw)
        .await
        .unwrap()
        .unwrap();
    for (_, _, replies) in &active {
        assert!(replies.iter().all(|r| r.check().is_ok()));
    }
    drop(catalog);
    for (_, _, replies) in active {
        assert!(
            replies
                .iter()
                .all(|r| r.check() == Err(TransportError::Cancelled))
        );
    }
}

#[tokio::test]
async fn idle_connections_are_bounded_per_listener_and_die_with_the_owner() {
    let catalog = Catalog::new().unwrap();
    let mut links = Vec::new();
    for name in ["a", "b", "c", "d"] {
        let (id, grant) = offer(&catalog, name, &Entries::new()).await;
        links.push((id, grant.link.clone()));
    }
    let old = links[0].0;
    let (links, peers) = spawn_blocking(move || {
        let mut peers = Vec::new();
        for (_, link) in &links {
            for _ in 0..4 {
                let mut peer = Peer::connect(link);
                peer.get(link.root(), 200);
                peers.push(peer);
            }
            Peer::connect(link).assert_disconnected();
        }
        let mut peer = peers.pop().unwrap();
        for _ in 1..64 {
            peer.get(links.last().unwrap().1.root(), 200);
        }
        peer.assert_disconnected();
        (links, peers)
    })
    .await
    .unwrap();
    assert_eq!(catalog.shutdown().await.unwrap(), 4);
    for peer in peers {
        peer.assert_disconnected();
    }
    // Parallel process tests can briefly inherit the close-on-exec listener
    // between fork and exec. The owner task itself has already been joined.
    timeout(Duration::from_secs(2), async {
        for (_, link) in links {
            while tokio::net::TcpStream::connect(link.peer()).await.is_ok() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    })
    .await
    .unwrap();
    let restarted = Catalog::new().unwrap();
    assert!(!restarted.status().unwrap().occupied());
    let new = restarted.reserve("a").unwrap();
    assert_ne!(old, new.work.id);
    assert_eq!(
        restarted.withdraw(old, true).await,
        Err(Rejection::Conflict)
    );
}

#[tokio::test]
async fn exact_store_fit_includes_reservations_and_rejects_one_more_byte_atomically() {
    let catalog = Catalog::new().unwrap();
    let last = files(&[("x", b"1")]);
    let last_size: usize = tree(&last).claims().iter().map(|o| o.1.len()).sum();
    let mut data = vec![0; STORE_BYTES as usize - 4096];
    for (i, chunk) in data.chunks_mut(MAX_DATA_BYTES).enumerate() {
        chunk[0] = i as u8;
    }
    let mut large = Entries::from([("data".into(), Some(data))]);
    let measured: usize = build(&large)
        .unwrap()
        .objects()
        .iter()
        .map(|o| o.raw_bytes().len())
        .sum();
    let data = large.get_mut("data").unwrap().as_mut().unwrap();
    data.resize(data.len() + STORE_BYTES as usize - measured - last_size, 0);
    let (first, grant) = offer(&catalog, "full", &large).await;
    drop((grant, large));
    let before = usage(&catalog).stored;
    let slot = catalog.reserve("extra").unwrap();
    let over = tree(&files(&[("x", b"12")]));
    let review = Review {
        id: slot.work.id,
        name: "extra".into(),
        root: over.root().clone(),
    };
    assert_eq!(slot.stage(&review, over), Err(Rejection::ShareLimit));
    drop(slot);
    assert_eq!(usage(&catalog).stored, before);
    let (slot, consent) = prepare(&catalog, "extra", &last);
    assert_eq!(usage(&catalog).stored, STORE_BYTES);
    catalog.withdraw(first, false).await.unwrap();
    assert_eq!(usage(&catalog).stored, last_size as u64);
    drop(
        slot.activate(consent, LoopbackTcpListener::bind)
            .await
            .unwrap(),
    );
    assert_eq!(catalog.shutdown().await.unwrap(), 1);
}

#[test]
fn review_limits_count_every_path_and_file_byte_before_deduplication() {
    let mut entries = Entries::new();
    for i in 0..16 {
        entries.insert(i.to_string(), None);
        for j in 0..255 {
            entries.insert(format!("{i}/{j}"), Some(Vec::new()));
        }
    }
    entries.remove("1/254");
    entries.insert("0/255".into(), Some(vec![0; STORE_BYTES as usize]));
    // 4,096 entries, 256 in one directory and 16 MiB of repetitive data.
    let verified = tree(&entries);
    assert!(verified.claims().len() < entries.len());
    entries.insert("1/254".into(), None);
    assert!(build(&entries).is_err());
    entries.remove("2/1");
    entries.remove("2/2");
    entries.insert("0/256".into(), None);
    assert!(build(&entries).is_err());
    entries.remove("0/256");
    entries.insert("1/0".into(), Some(vec![0]));
    assert!(build(&entries).is_err());
}

#[test]
fn inclusive_metadata_work_and_generation_bounds_do_not_wrap() {
    let tree = tree(&files(&[("page", b"a")]));
    let mut cost = Usage::default();
    cost.tree(&tree, &[]).unwrap();
    let mut exact = Usage {
        metadata: METADATA - cost.metadata,
        stored: 0,
    };
    exact.tree(&tree, &[]).unwrap();
    let mut over = Usage {
        metadata: METADATA - cost.metadata + 1,
        stored: 0,
    };
    assert_eq!(over.tree(&tree, &[]), Err(Rejection::ShareLimit));
    assert_eq!(preparation(LIMITS), Ok(TEMPORARY));
    for extra in [LIMITS.max_content_bytes + 1, u64::MAX] {
        assert_eq!(
            preparation(SnapshotLimits {
                max_content_bytes: extra,
                ..LIMITS
            }),
            Err(Rejection::ShareLimit)
        );
    }
    assert_eq!(charge(u64::MAX, 1, STORE_BYTES), Err(Rejection::ShareLimit));
    let catalog = Catalog::new().unwrap();
    catalog.table.lock().unwrap().generation = u64::MAX - 1;
    drop(catalog.reserve("last").unwrap());
    assert!(matches!(
        catalog.reserve("last"),
        Err(Rejection::ShareLimit)
    ));
    assert_eq!(catalog.select(None), Ok(None));
}
