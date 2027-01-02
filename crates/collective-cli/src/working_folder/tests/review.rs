use std::fs::{self, File, Permissions};
use std::io::ErrorKind;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::os::unix::net::UnixListener;
use std::path::Path;
use std::sync::Arc;

use collective_fs::public_v1::Error as EntityError;
use collective_fs::public_v1::build::{Batch, Input, SnapshotLimits, build_snapshot};
use collective_fs::public_v1::reader::ReadError;
use collective_host::{Host, HostCapabilities, HostConfig};
use collective_object::{
    Cid, CidVersion, CommitBounds, FormatPolicy::DurableOnly, HashAlgorithm, ObjectBounds,
    ObjectError,
};
use collective_runtime::{CancellationToken, ChaCha20RngSource, ManualClock, TaskGroup};
use collective_storage::ProtectedMemoryStore;
use collective_storage::protection::scripted::{ScriptedEntropy, ScriptedKeyProvider};
use collective_tokio::TokioTaskSpawner;
use collective_transport::{LoopbackPeerTransport, PeerId};
use tokio::runtime::Handle;

use super::{at, fixture};
use crate::working_folder::review::{Base, BaseError, Change, Entry, ReviewFolder};
use crate::working_folder::{Error, Registry, encode_edition};

const MAX_INLINE_BYTES: usize = 16_384;

fn snapshot_at(path: &Path) -> Batch {
    let mut registry = Registry::new(&path.parent().unwrap().join("account")).unwrap();
    registry.bind(at(path), &[]).unwrap();
    registry
        .review(&at(path), Base::empty(), CancellationToken::new())
        .unwrap()
        .revalidate(Base::empty())
        .unwrap()
}

struct Editions {
    host: Host,
    store: ProtectedMemoryStore,
    keys: Arc<ScriptedKeyProvider>,
    transport: Arc<LoopbackPeerTransport>,
}

impl Editions {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new());
        let transport = Arc::new(LoopbackPeerTransport::new(clock.clone()));
        let keys = Arc::new(ScriptedKeyProvider::new(ScriptedEntropy::new(42)));
        let store = ProtectedMemoryStore::with_policy(1 << 30, keys.clone(), DurableOnly);
        store.create().unwrap();
        let host = Host::new(
            HostConfig::new(PeerId::new("writer"))
                .with_known_peers([PeerId::new("other")])
                .with_bounds(ObjectBounds::PUBLIC_V1)
                .with_commit_bounds(CommitBounds::PUBLIC_V1)
                .with_policy(DurableOnly),
            HostCapabilities::new(
                clock,
                Arc::new(ChaCha20RngSource::new(1)),
                TaskGroup::new(Arc::new(TokioTaskSpawner::new(Handle::current()))),
                transport.clone(),
                store.store(),
            ),
        );
        Self {
            host,
            store,
            keys,
            transport,
        }
    }

    async fn save(&self, snapshot: &Batch, note: &str) -> Cid {
        for (cid, raw) in snapshot.objects() {
            self.store
                .store()
                .put_object(cid, raw.into())
                .await
                .unwrap();
        }
        self.commit(&snapshot.root, note).await
    }

    async fn commit(&self, root: &Cid, note: &str) -> Cid {
        let (cid, raw) = encode_edition(root, None, note).unwrap().into_parts();
        let store = self.store.store();
        store.put_object(&cid, raw.into()).await.unwrap();
        store.flush().await.unwrap();
        cid
    }

    async fn base(&self, cid: &Cid) -> Base {
        Base::read(&self.host.local_reader(), cid).await.unwrap()
    }
}

#[tokio::test(flavor = "current_thread")]
async fn a_subdirectory_reviews_every_sibling_but_never_opens_an_excluded_subtree() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    fs::create_dir(town.join("pages")).unwrap();
    fs::create_dir(town.join("retired")).unwrap();
    fs::write(town.join("retired/page"), b"old").unwrap();
    fs::write(town.join("pages/year"), b"1890\n").unwrap();
    fs::write(town.join("map"), [0, 1]).unwrap();
    fs::write(town.join(".gitignore"), b"*.swp\n").unwrap();
    registry
        .bind(at(&town), &["pages/cache", "private", "later"])
        .unwrap();
    let caller = at(town.join("pages"));
    let editions = Editions::new();
    let first = editions.save(&snapshot_at(&town), "first").await;

    fs::remove_file(town.join("retired/page")).unwrap();
    fs::remove_dir(town.join("retired")).unwrap();
    fs::write(town.join("pages/year"), b"1891\n").unwrap();
    fs::write(town.join("map"), [0, 2, 3]).unwrap();
    fs::write(town.join(".note.swp"), b"not for sharing").unwrap();
    fs::write(town.join("pages/private"), b"").unwrap();
    fs::create_dir(town.join("pages/cache2")).unwrap();
    let included = snapshot_at(&town);
    fs::write(town.join("private"), b"left out").unwrap();
    fs::create_dir(town.join("pages/cache")).unwrap();
    symlink(&dir.0, town.join("pages/cache/unsafe child")).unwrap();

    let review = registry
        .review(
            &caller,
            editions.base(&first).await,
            CancellationToken::new(),
        )
        .unwrap();
    assert_eq!(review.folder().root(), town);
    assert_eq!(review.expected_base(), Some(&first));
    let report = review.to_string();
    for row in [
        "Changed: pages/year (5 B -> 5 B; \"1890\\n\" -> \"1891\\n\")",
        "Changed: map (2 B -> 3 B)",
        "Unchanged: .gitignore (6 B)",
        "Added: .note.swp (15 B)",
        "Added: pages/private (0 B)",
        "Added: pages/cache2 (directory)",
        "Removed: retired (directory)",
        "Removed: retired/page (3 B)",
        "Excluded: pages/cache",
        "Excluded: private",
        "Excluded: later",
    ] {
        assert!(report.lines().any(|line| line == row), "{row}");
    }
    assert!(!report.contains("not for sharing"));
    assert!(!review.changes().contains_key("private"));
    assert!(!review.changes().contains_key("pages/cache"));

    fs::write(town.join("pages/cache/new"), b"ignored").unwrap();
    let snapshot = review.revalidate(editions.base(&first).await).unwrap();
    fs::write(town.join("pages/year"), b"1892\n").unwrap();
    assert!(snapshot == included);
    assert_eq!(fs::read(town.join("private")).unwrap(), b"left out");
    assert!(editions.transport.recorded_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn only_a_complete_scan_and_complete_offline_base_can_propose_removal() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    let path = town.join("pages/map");
    fs::create_dir(town.join("pages")).unwrap();
    fs::write(&path, vec![7; MAX_INLINE_BYTES + 1]).unwrap();
    registry.bind(at(&town), &[]).unwrap();
    let caller = at(&town);
    let editions = Editions::new();
    let snapshot = snapshot_at(&town);
    let first = editions.save(&snapshot, "map").await;

    fs::set_permissions(&path, Permissions::from_mode(0o000)).unwrap();
    // Privileged runners may still have read access.
    if File::open(&path).is_err() {
        assert!(matches!(
            registry.review(&caller, editions.base(&first).await, CancellationToken::new()),
            Err(Error::Inaccessible { path: blocked, source })
                if blocked == path && source.kind() == ErrorKind::PermissionDenied
        ));
    }
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    fs::remove_file(&path).unwrap();
    let review = registry
        .review(
            &caller,
            editions.base(&first).await,
            CancellationToken::new(),
        )
        .unwrap();
    assert!(
        matches!(review.changes()["pages/map"], Change::Removed(Entry::File { bytes }) if bytes == MAX_INLINE_BYTES + 1)
    );

    let local = editions.host.local_reader();
    let cancelled = CancellationToken::new();
    cancelled.cancel();
    assert!(matches!(
        Base::read(&editions.host.local_reader_with_cancel(cancelled), &first).await,
        Err(BaseError::ReadCommit(source)) if source.is_cancelled()
    ));
    let store = editions.store.store();
    assert_eq!(snapshot.objects().len(), 4);
    for ((cid, raw), expected) in snapshot
        .objects()
        .zip(["pages/map", "pages/map", "pages", ""])
    {
        store.delete_object(cid).await.unwrap();
        let Err(BaseError::Tree(error)) = Base::read(&local, &first).await else {
            panic!("expected failure at {expected}")
        };
        assert_eq!(error.path, expected);
        assert!(matches!(error.source, ReadError::Fetch { source, .. }
            if source.cid() == Some(cid) && source.is_unavailable_locally()));
        store.put_object(cid, raw.into()).await.unwrap();
    }
    editions.keys.reject_next_record();
    assert!(matches!(
        Base::read(&local, &first).await,
        Err(BaseError::ReadCommit(source)) if !source.is_unavailable_locally()
    ));
    assert!(editions.transport.recorded_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn a_base_never_uses_draft_bytes_or_counts_only_distinct_files() {
    let editions = Editions::new();
    let local = editions.host.local_reader();
    assert!(matches!(
        Base::read(&local, &Cid::from_draft_sha256(b"preview")).await,
        Err(BaseError::InvalidCommit(
            ObjectError::UnsupportedCidVersion { .. }
        ))
    ));

    let bytes = vec![7; 1 << 20];
    let buffers = [bytes.as_slice()];
    let paths: Vec<_> = (0..17).map(|n| format!("copy{n:02}")).collect();
    let files: Vec<_> = paths
        .iter()
        .map(|path| Input::File {
            path,
            buffers: &buffers,
        })
        .collect();
    let tree = build_snapshot(
        &files,
        SnapshotLimits {
            max_entries: 17,
            max_content_bytes: 17 << 20,
        },
    )
    .unwrap();
    let commit = editions.save(&tree, "too large to review").await;
    let Err(BaseError::Tree(error)) = Base::read(&local, &commit).await else {
        panic!("accepted a 17 MiB base")
    };
    assert_eq!(error.path, "copy16");
    assert!(matches!(error.source, ReadError::ResourceLimit));
    assert!(editions.transport.recorded_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn a_cid_valid_directory_with_inconsistent_links_cannot_supply_a_base() {
    let editions = Editions::new();
    let raw = include_bytes!(
        "../../../../../spec/vectors/public-filesystem-v1/malformed/missing-link.bin"
    );
    let cid = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, raw).unwrap();
    editions
        .store
        .store()
        .put_object(&cid, Arc::from(raw.as_slice()))
        .await
        .unwrap();
    let saved = editions.commit(&cid, "bad links").await;
    let Err(BaseError::Tree(error)) = Base::read(&editions.host.local_reader(), &saved).await
    else {
        panic!("accepted inconsistent directory")
    };
    assert!(error.path.is_empty());
    assert!(matches!(
        error.source,
        ReadError::Entity {
            source: EntityError::Object {
                source: ObjectError::LinkMismatch { .. },
                ..
            },
            ..
        }
    ));
    assert!(editions.transport.recorded_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn an_empty_mount_point_cannot_turn_saved_files_into_removals() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    let away = dir.0.join("away");
    fs::write(town.join("page"), b"1890").unwrap();
    registry.bind(at(&town), &[]).unwrap();
    let editions = Editions::new();
    let saved = editions.save(&snapshot_at(&town), "first").await;
    let caller = at(&town);
    let review = |base| registry.review(&caller, base, CancellationToken::new());
    let reviewed = review(editions.base(&saved).await).unwrap();

    fs::rename(&town, &away).unwrap();
    fs::create_dir(&town).unwrap();
    assert!(matches!(
        registry.review(&at(&town), editions.base(&saved).await, CancellationToken::new()),
        Err(Error::Changed(path)) if path == town
    ));
    assert!(matches!(
        reviewed.revalidate(editions.base(&saved).await),
        Err(Error::Changed(path)) if path == town
    ));

    fs::remove_dir(&town).unwrap();
    fs::rename(&away, &town).unwrap();
    let restored = review(editions.base(&saved).await).unwrap();
    assert!(matches!(restored.changes()["page"], Change::Unchanged(_)));
}

#[tokio::test(flavor = "current_thread")]
async fn a_different_commit_even_with_the_same_root_or_an_inconsistent_scope_cannot_be_used() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    let caller = at(&town);
    registry.bind(at(&town), &["notes"]).unwrap();
    let editions = Editions::new();
    let empty = snapshot_at(&town);
    let initial = registry
        .review(&caller, Base::empty(), CancellationToken::new())
        .unwrap();
    assert!(initial.changes().is_empty());
    let first = editions.save(&empty, "first").await;
    assert!(
        matches!(initial.revalidate(editions.base(&first).await), Err(Error::BaseChanged(path)) if path == town)
    );
    let reviewed = registry
        .review(
            &caller,
            editions.base(&first).await,
            CancellationToken::new(),
        )
        .unwrap();
    let next = editions.save(&empty, "second").await;
    assert!(
        matches!(reviewed.revalidate(editions.base(&next).await), Err(Error::BaseChanged(path)) if path == town)
    );

    fs::create_dir(town.join("notes")).unwrap();
    fs::write(town.join("notes/private"), b"excluded").unwrap();
    let other = editions.save(&snapshot_at(&town), "wrong scope").await;
    fs::remove_file(town.join("notes/private")).unwrap();
    fs::remove_dir(town.join("notes")).unwrap();
    assert!(matches!(
        registry.review(&caller, editions.base(&other).await, CancellationToken::new()),
        Err(Error::ExcludedInBase(path)) if path == town.join("notes")
    ));
}

#[test]
fn confirmation_rechecks_names_identities_and_same_length_bytes_from_the_bound_root() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    let page = town.join("page");
    fs::create_dir(town.join("pages")).unwrap();
    fs::write(&page, b"1890").unwrap();
    registry.bind(at(&town), &[]).unwrap();
    let caller = at(town.join("pages"));
    let review = || {
        registry
            .review(&caller, Base::empty(), CancellationToken::new())
            .unwrap()
    };

    let initial = review();
    assert!(matches!(
        initial.changes()["page"],
        Change::Added(Entry::File { bytes: 4 })
    ));
    fs::write(&page, b"1891").unwrap();
    assert!(
        matches!(initial.revalidate(Base::empty()), Err(Error::Inaccessible { path, .. }) if path == page)
    );

    let before = review();
    fs::rename(&page, dir.0.join("original")).unwrap();
    fs::write(&page, b"1891").unwrap();
    assert!(
        matches!(before.revalidate(Base::empty()), Err(Error::Inaccessible { path, .. }) if path == page)
    );

    let before = review();
    fs::write(town.join(".note"), b"new").unwrap();
    assert!(
        matches!(before.revalidate(Base::empty()), Err(Error::Inaccessible { path, .. }) if path == town.join(".note"))
    );
    let before = review();
    fs::remove_file(&page).unwrap();
    assert!(
        matches!(before.revalidate(Base::empty()), Err(Error::Inaccessible { path, .. }) if path == page)
    );

    let fresh = review();
    assert!(fresh.revalidate(Base::empty()).unwrap() == snapshot_at(&town));
    let before = review();
    fs::rename(&town, dir.0.join("moved")).unwrap();
    fs::create_dir_all(town.join("pages")).unwrap();
    assert!(matches!(
        before.revalidate(Base::empty()),
        Err(Error::Changed(_))
    ));
}

#[test]
fn review_counts_only_included_names_and_rechecks_the_same_limit() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    fs::write(town.join("private"), b"left out").unwrap();
    registry.bind(at(&town), &["private"]).unwrap();
    for n in 0..4096 {
        File::create(town.join(format!("p{n}"))).unwrap();
    }
    let caller = at(&town);
    let review = || registry.review(&caller, Base::empty(), CancellationToken::new());
    let approved = review().unwrap();
    assert_eq!(approved.changes().len(), 4096);
    File::create(town.join("extra")).unwrap();
    assert!(matches!(approved.revalidate(Base::empty()),
        Err(Error::Inaccessible { source, .. }) if source.kind() == ErrorKind::FileTooLarge));
    assert!(matches!(review(),
        Err(Error::Inaccessible { source, .. }) if source.kind() == ErrorKind::FileTooLarge));
}

#[test]
fn reviewed_content_can_fill_the_budget_before_framing_but_repeats_are_not_free() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    registry.bind(at(&town), &[]).unwrap();
    let caller = at(&town);
    let review = || registry.review(&caller, Base::empty(), CancellationToken::new());
    let mut bytes = vec![0; 16 << 20];
    for (i, part) in bytes.chunks_mut(1 << 20).enumerate() {
        part[0] = i as u8;
    }
    fs::write(town.join("map"), &bytes).unwrap();
    let tree = review().unwrap().revalidate(Base::empty()).unwrap();
    assert!(tree.objects().map(|(_, raw)| raw.len()).sum::<usize>() > bytes.len());
    fs::write(town.join("map"), &bytes[..(8 << 20) + 1]).unwrap();
    fs::write(town.join("copy"), &bytes[..(8 << 20) + 1]).unwrap();
    assert!(matches!(review(),
        Err(Error::Inaccessible { source, .. }) if source.kind() == ErrorKind::FileTooLarge));
}

#[test]
fn rejects_unsafe_entries_even_at_an_exclusion_boundary_and_names_the_blocker() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    fs::create_dir(town.join("pages")).unwrap();
    registry.bind(at(&town), &["pages/private"]).unwrap();
    let caller = at(&town);
    let review = || registry.review(&caller, Base::empty(), CancellationToken::new());
    let blocked = |name: &str, kind| {
        assert!(
            matches!(review(), Err(Error::Inaccessible { path, source })
            if path == town.join(name) && source.kind() == kind),
            "{name}"
        );
        fs::remove_file(town.join(name)).unwrap();
    };

    let unsafe_dir = town.join("bad folder");
    fs::create_dir(&unsafe_dir).unwrap();
    assert!(matches!(
        registry.review(&at(&unsafe_dir), Base::empty(), CancellationToken::new()),
        Err(Error::Inaccessible { path, .. }) if path == unsafe_dir
    ));
    fs::remove_dir(unsafe_dir).unwrap();
    fs::write(town.join("pages/bad name"), b"").unwrap();
    blocked("pages/bad name", ErrorKind::InvalidData);
    let account = dir.0.join("account/state");
    fs::write(&account, b"private").unwrap();
    fs::hard_link(&account, town.join("pages/linked")).unwrap();
    blocked("pages/linked", ErrorKind::Unsupported);
    let pending = review().unwrap();
    symlink(&account, town.join("pages/private")).unwrap();
    assert!(pending.revalidate(Base::empty()).is_err());
    blocked("pages/private", ErrorKind::Unsupported);
    let _socket = UnixListener::bind(town.join("pages/socket")).unwrap();
    blocked("pages/socket", ErrorKind::Unsupported);
    File::create(town.join("pages/big"))
        .unwrap()
        .set_len((16 << 20) + 1)
        .unwrap();
    blocked("pages/big", ErrorKind::FileTooLarge);
    assert_eq!(fs::read(account).unwrap(), b"private");
}

#[test]
fn cancellation_and_declining_leave_the_draft_and_account_untouched() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    registry.bind(at(&town), &[]).unwrap();
    let caller = at(&town);
    fs::write(town.join("page"), b"edited").unwrap();
    let original = snapshot_at(&town);
    let cancel = CancellationToken::new();
    let pending = registry
        .review(&caller, Base::empty(), cancel.clone())
        .unwrap();
    cancel.cancel();
    assert!(matches!(
        pending.revalidate(Base::empty()),
        Err(Error::Cancelled)
    ));
    assert!(matches!(
        registry.review(&caller, Base::empty(), cancel),
        Err(Error::Cancelled)
    ));
    drop(
        registry
            .review(&caller, Base::empty(), CancellationToken::new())
            .unwrap(),
    );
    assert!(snapshot_at(&town) == original);
    assert_eq!(fs::read_dir(dir.0.join("account")).unwrap().count(), 0);
}
