//! In-memory wiring for ADR 0023, not a preview command or a durable edition.
#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::sync::Arc;

use collective_fs::EntityError;
use collective_fs::draft::file::MAX_INLINE_BYTES;
use collective_fs::draft::reader::{ReadError as PathError, Reader};
use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_host::{
    CommitOptions, HistoryFormat, Host, HostCapabilities, HostConfig, LocalReader, ReadError,
    ReadTelemetry,
};
use collective_object::{Cid, FormatPolicy, ObjectError, ObjectKey, ObjectRef};
use collective_runtime::{ChaCha20RngSource, ManualClock, TaskGroup};
use collective_storage::{LocalStore, LocalStoreError, MemoryLocalStore};
use collective_tokio::TokioTaskSpawner;
use collective_transport::{LoopbackPeerTransport, PeerId};
use tokio::runtime::Handle;

const PATH: &str = "pages/year.txt";
const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;

async fn open(local: &LocalReader<'_>, root: &ObjectRef) -> Result<Vec<u8>, PathError<ReadError>> {
    let mut reader = Reader::new(root.clone(), DRAFT, async |cid| {
        let object = local.fetch_object_bytes(cid).await?;
        assert_eq!(
            object.telemetry,
            ReadTelemetry {
                local_hits: 1,
                ..ReadTelemetry::default()
            }
        );
        Ok::<_, ReadError>(object.raw_bytes)
    })
    .unwrap();
    reader.read_file(PATH).await
}

#[tokio::test(flavor = "current_thread")]
async fn every_hop_from_a_saved_commit_stays_local_even_on_a_miss() {
    let clock = Arc::new(ManualClock::new());
    let transport = Arc::new(LoopbackPeerTransport::new(clock.clone()));
    let host = |config: HostConfig, store: Arc<MemoryLocalStore>| {
        Host::new(
            config.with_history_format(HistoryFormat::NamespacedV1),
            HostCapabilities::new(
                clock.clone(),
                Arc::new(ChaCha20RngSource::new(1)),
                TaskGroup::new(Arc::new(TokioTaskSpawner::new(Handle::current()))),
                transport.clone(),
                store,
            ),
        )
    };
    let peer = PeerId::new("archive");
    let archive = Arc::new(MemoryLocalStore::unlimited());
    let publisher = host(HostConfig::new(peer.clone()), archive.clone());
    transport.register_peer(peer.clone(), publisher.peer_handler());
    let store = Arc::new(MemoryLocalStore::unlimited());
    let reader = host(
        HostConfig::new(PeerId::new("reader")).with_known_peers([peer]),
        store.clone(),
    );

    let bytes = vec![b'7'; MAX_INLINE_BYTES + 1];
    let snapshot = build_snapshot(
        &[SnapshotEntry::File {
            path: PATH,
            bytes: &bytes,
        }],
        SnapshotLimits {
            max_entries: 2,
            max_content_bytes: bytes.len() as u64,
        },
        DRAFT,
    )
    .unwrap();
    publisher
        .write_objects(snapshot.objects().iter().cloned(), &[])
        .await
        .unwrap();
    let saved = publisher
        .commit_edition(
            vec![],
            snapshot.root().clone(),
            "year",
            &CommitOptions::new(),
        )
        .await
        .unwrap();
    let cid = saved.commit_ref.cid();
    store
        .put_object(cid, archive.get_durable_object(cid).unwrap())
        .await
        .unwrap();
    let local = reader.local_reader();
    let edition = local.read_commit(&saved.commit_ref).await.unwrap();
    let root = edition.commit.data_root();

    // Restore one object at a time: root, subdirectory, file, then data.
    for object in snapshot.objects().iter().rev() {
        let cid = object.cid();
        assert_eq!(
            open(&local, root).await,
            Err(PathError::Fetch {
                cid: cid.clone(),
                source: ReadError::UnavailableLocally {
                    cid: cid.clone(),
                    telemetry: ReadTelemetry::default()
                },
            })
        );
        store
            .put_object(cid, archive.get_durable_object(cid).unwrap())
            .await
            .unwrap();
    }
    assert_eq!(open(&local, root).await.unwrap(), bytes);
    let keyed = ObjectRef::keyed(root.cid().clone(), ObjectKey::from_array([1; 32]));
    assert!(matches!(
        open(&local, &keyed).await,
        Err(PathError::Entity {
            source: EntityError::Object(ObjectError::ReferenceCodecMismatch),
            ..
        })
    ));

    let leaf = &snapshot.objects()[0];
    assert!(store.corrupt_stored_object(leaf.cid()));
    assert!(matches!(
        open(&local, root).await,
        Err(PathError::Fetch {
            cid, source: ReadError::LocalStore { source: LocalStoreError::CorruptLocalData(_), .. }
        }) if cid == *leaf.cid()
    ));

    // A CID-valid directory with the wrong links cannot establish an absent name.
    let bad =
        include_bytes!("../../../spec/vectors/draft-directory-v0/malformed/link-mismatch.bin");
    let cid = Cid::from_draft_sha256(bad);
    store
        .put_object(&cid, Arc::from(bad.as_slice()))
        .await
        .unwrap();
    assert!(matches!(
        open(&local, &ObjectRef::public(cid)).await,
        Err(PathError::Entity {
            source: EntityError::Object(ObjectError::LinkMismatch { .. }),
            ..
        })
    ));
    assert!(transport.recorded_calls().is_empty());

    store.delete_object(leaf.cid()).await.unwrap();
    let fetched = reader.fetch_object_bytes(leaf.cid()).await.unwrap();
    assert_eq!(fetched.raw_bytes(), leaf.raw_bytes());
    assert_eq!(transport.recorded_calls().len(), 1);
}
