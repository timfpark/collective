//! Inspect a partial local history while a configured peer holds every object.

use std::collections::BTreeSet;
use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Waker};

use collective_host::{
    CachePolicy, CommitOptions, CommitParentRef, HistoryFormat, HistoryWalkOptions, Host,
    HostConfig, PublishedCommit, ReadError, ReadHintContext, ReadPeerHints, ReadTelemetry,
};
use collective_object::{Cid, ObjectError, ObjectKey, ObjectRef};
use collective_runtime::{BoxFuture, CancellationToken};
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore};
use collective_transport::PeerId;

use crate::harness::{ControllableStore, TestNet, block_on_ready, decode_test_node};

struct History {
    net: TestNet,
    host: Host,
    store: Arc<ControllableStore>,
    first: PublishedCommit,
    tip: PublishedCommit,
}

fn history() -> History {
    let net = TestNet::new();
    let (peer, archive, dag) = net.publish_sample_public(PeerId::new("archive"), 1, true);
    let first = block_on_ready(peer.commit_edition(
        vec![],
        dag.branch_refs["branch-a"].clone(),
        "first",
        &CommitOptions::new(),
    ))
    .unwrap();
    let tip = block_on_ready(peer.commit_edition(
        vec![CommitParentRef::bare(first.commit_ref.cid().clone())],
        dag.published.root_ref,
        "second",
        &CommitOptions::new(),
    ))
    .unwrap();
    let store = Arc::new(ControllableStore::new(Arc::new(
        MemoryLocalStore::unlimited(),
    )));
    for cid in [tip.commit_ref.cid(), tip.commit.data_root().cid()] {
        block_on_ready(store.put_object(cid, archive.get_durable_object(cid).unwrap())).unwrap();
    }
    let host = net.host(
        HostConfig::new(PeerId::new("reader"))
            .with_known_peers([peer.peer_id().clone()])
            .with_history_format(HistoryFormat::NamespacedV1)
            .with_cache_policy(CachePolicy::Disabled),
        2,
        store.clone(),
    );
    History {
        net,
        host,
        store,
        first,
        tip,
    }
}

fn hits(local_hits: u64) -> ReadTelemetry {
    ReadTelemetry {
        local_hits,
        ..ReadTelemetry::default()
    }
}

#[derive(Default)]
struct Hints(AtomicUsize);

impl ReadPeerHints for Hints {
    fn preferred_peers<'a>(
        &'a self,
        _: &'a Cid,
        _: ReadHintContext<'a>,
    ) -> BoxFuture<'a, BTreeSet<PeerId>> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { BTreeSet::new() })
    }
}

#[test]
fn local_misses_and_history_gaps_never_route_even_with_remote_walk_options() {
    let History {
        net,
        host,
        first,
        tip,
        ..
    } = history();
    let hints = Arc::new(Hints::default());
    let host = host.with_read_peer_hints(hints.clone());
    let local = host.local_reader();
    let options = HistoryWalkOptions::new().with_allow_remote_fetch(true);
    let missing = |reference: &ObjectRef| ReadError::UnavailableLocally {
        cid: reference.cid().clone(),
        telemetry: hits(0),
    };
    block_on_ready(async {
        let selected = local.read_commit(&tip.commit_ref).await.unwrap();
        assert_eq!(selected.commit, tip.commit);
        assert_eq!(selected.telemetry, hits(1));
        let root = local
            .read_object(selected.commit.data_root())
            .await
            .unwrap();
        assert_eq!(root.telemetry, hits(1));
        decode_test_node(&root.object).unwrap();
        assert_eq!(
            local.read_commit(&first.commit_ref).await.unwrap_err(),
            missing(&first.commit_ref)
        );
        assert_eq!(
            local
                .walk_commit_history(&first.commit_ref, &options)
                .await
                .unwrap_err(),
            missing(&first.commit_ref)
        );
        assert_eq!(
            local
                .read_object(first.commit.data_root())
                .await
                .unwrap_err(),
            missing(first.commit.data_root())
        );

        let bounded = local
            .walk_commit_history(&tip.commit_ref, &options.clone().with_max_depth(0))
            .await
            .unwrap();
        assert!(bounded.truncated);
        assert!(bounded.stopped_parents.is_empty());
        let walk = local
            .walk_commit_history(&tip.commit_ref, &options)
            .await
            .unwrap();
        assert_eq!(walk.visited_cids(), [tip.commit_ref.cid().clone()]);
        assert_eq!(walk.unavailable_parents(), [first.commit_ref.cid()]);
        assert_eq!(walk.stopped_parents[0].referenced_by, *tip.commit_ref.cid());
        assert!(!walk.truncated);
        assert_eq!(walk.telemetry, hits(1));
        assert_eq!(hints.0.load(Ordering::Relaxed), 0);
        assert!(net.transport.recorded_calls().is_empty());

        // The same host can still reach the exact missing objects outside this view.
        let remote = host
            .walk_commit_history(&tip.commit_ref, &options)
            .await
            .unwrap();
        assert_eq!(remote.entries[1].commit, first.commit);
        assert_eq!(remote.telemetry.remote_fetches, 1);
        assert_eq!(
            host.read_commit(&first.commit_ref).await.unwrap().commit,
            first.commit
        );
        assert_eq!(
            host.read_object(first.commit.data_root())
                .await
                .unwrap()
                .telemetry
                .remote_fetches,
            1
        );
        assert_eq!(hints.0.load(Ordering::Relaxed), 3);
        assert_eq!(net.transport.recorded_calls().len(), 3);
    });
}

#[test]
fn local_verification_distinguishes_wrong_bytes_reference_links_and_schema() {
    let History {
        net,
        host,
        store,
        tip,
        ..
    } = history();
    let local = host.local_reader();
    let commit = &tip.commit_ref;
    let root = tip.commit.data_root();
    let keyed = |r: &ObjectRef| ObjectRef::keyed(r.cid().clone(), ObjectKey::from_array([1; 32]));
    block_on_ready(async {
        // Invalid framing must not be parsed before the CID mismatch is reported.
        store.override_get(commit.cid().clone(), Arc::from([0xff]));
        store.override_get(root.cid().clone(), Arc::from([0xff]));
        for error in [
            local.read_commit(commit).await.unwrap_err(),
            local.fetch_object_bytes(root.cid()).await.unwrap_err(),
        ] {
            assert_eq!(*error.telemetry(), hits(1));
            assert!(matches!(
                error,
                ReadError::LocalStore {
                    source: LocalStoreError::CorruptLocalData(_),
                    ..
                }
            ));
        }
        for error in [
            local.read_commit(&keyed(commit)).await.unwrap_err(),
            local.read_object(&keyed(root)).await.unwrap_err(),
        ] {
            assert!(matches!(
                error,
                ReadError::Object {
                    source: ObjectError::ReferenceCodecMismatch,
                    ..
                }
            ));
        }

        let invalid = async |raw: &[u8]| {
            let cid = Cid::from_draft_sha256(raw);
            store.put_object(&cid, Arc::from(raw)).await.unwrap();
            local
                .read_commit(&ObjectRef::public(cid))
                .await
                .unwrap_err()
        };
        let links = include_bytes!(
            "../../../../spec/vectors/draft-namespaced-commit-v0/malformed/parent-instead-of-root.bin"
        );
        let schema = include_bytes!(
            "../../../../spec/vectors/draft-namespaced-commit-v0/malformed/unknown-version.bin"
        );
        assert!(matches!(
            invalid(links).await,
            ReadError::Object {
                source: ObjectError::LinkMismatch { .. },
                ..
            }
        ));
        assert!(matches!(
            invalid(schema).await,
            ReadError::Object {
                source: ObjectError::UnsupportedSchema(_),
                ..
            }
        ));
        assert!(net.transport.recorded_calls().is_empty());
    });
}

#[test]
fn caller_and_shutdown_interrupt_local_lookups_without_losing_walk_telemetry() {
    let History {
        net,
        host,
        store,
        first,
        tip,
    } = history();
    let mut cx = Context::from_waker(Waker::noop());
    let cancel = CancellationToken::new();
    let local = host.local_reader_with_cancel(cancel.clone());
    let gate = store.gate_get(first.commit_ref.cid().clone());
    let options = HistoryWalkOptions::new();
    let mut walk = pin!(local.walk_commit_history(&tip.commit_ref, &options));
    assert!(walk.as_mut().poll(&mut cx).is_pending());
    assert!(gate.is_entered());
    cancel.cancel();
    gate.release_ok();
    assert_eq!(
        block_on_ready(walk).unwrap_err(),
        ReadError::Cancelled { telemetry: hits(1) }
    );
    assert!(
        block_on_ready(local.read_commit(&tip.commit_ref))
            .unwrap_err()
            .is_cancelled()
    );

    let local = host.local_reader();
    let cid = first.commit.data_root().cid();
    let gate = store.gate_get(cid.clone());
    let mut fetch = pin!(local.fetch_object_bytes(cid));
    assert!(fetch.as_mut().poll(&mut cx).is_pending());
    assert!(gate.is_entered());
    host.shutdown();
    assert_eq!(
        block_on_ready(fetch).unwrap_err(),
        ReadError::Cancelled { telemetry: hits(0) }
    );
    assert!(
        block_on_ready(local.read_object(tip.commit.data_root()))
            .unwrap_err()
            .is_cancelled()
    );
    assert!(net.transport.recorded_calls().is_empty());
}
