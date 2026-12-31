use std::fs::{self, File, Permissions};
use std::io::ErrorKind;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::os::unix::net::UnixListener;
use std::sync::Arc;

use collective_fs::EntityError;
use collective_fs::draft::file::MAX_INLINE_BYTES;
use collective_fs::draft::snapshot::Snapshot;
use collective_host::{CommitOptions, Host, HostCapabilities, HostConfig};
use collective_object::{Cid, ObjectError, ObjectRef};
use collective_runtime::{CancellationToken, ChaCha20RngSource, ManualClock, TaskGroup};
use collective_storage::{LocalStore, MemoryLocalStore};
use collective_tokio::TokioTaskSpawner;
use collective_transport::{LoopbackPeerTransport, PeerId};
use tokio::runtime::Handle;

use super::{at, fixture};
use crate::import::import_directory;
use crate::session::STORE_BYTES;
use crate::working_folder::Error;
use crate::working_folder::review::{Base, BaseError, Change, Entry, ReviewFolder};

struct Editions {
    host: Host,
    store: Arc<MemoryLocalStore>,
    transport: Arc<LoopbackPeerTransport>,
}

impl Editions {
    fn new() -> Self {
        let clock = Arc::new(ManualClock::new());
        let transport = Arc::new(LoopbackPeerTransport::new(clock.clone()));
        let store = Arc::new(MemoryLocalStore::unlimited());
        let host = Host::new(
            HostConfig::new(PeerId::new("writer")).with_known_peers([PeerId::new("other")]),
            HostCapabilities::new(
                clock,
                Arc::new(ChaCha20RngSource::new(1)),
                TaskGroup::new(Arc::new(TokioTaskSpawner::new(Handle::current()))),
                transport.clone(),
                store.clone(),
            ),
        );
        Self {
            host,
            store,
            transport,
        }
    }

    async fn save(&self, snapshot: &Snapshot, note: &str) -> Cid {
        self.host
            .write_objects(snapshot.objects().iter().cloned(), &[])
            .await
            .unwrap();
        self.host
            .commit_edition(vec![], snapshot.root().clone(), note, &CommitOptions::new())
            .await
            .unwrap()
            .commit_ref
            .cid()
            .clone()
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
    let first = editions
        .save(&import_directory(&town).unwrap(), "first")
        .await;

    fs::remove_file(town.join("retired/page")).unwrap();
    fs::remove_dir(town.join("retired")).unwrap();
    fs::write(town.join("pages/year"), b"1891\n").unwrap();
    fs::write(town.join("map"), [0, 2, 3]).unwrap();
    fs::write(town.join(".note.swp"), b"not for sharing").unwrap();
    fs::write(town.join("pages/private"), b"").unwrap();
    fs::create_dir(town.join("pages/cache2")).unwrap();
    let included = import_directory(&town).unwrap();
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
    assert_eq!(snapshot, included);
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
    let snapshot = import_directory(&town).unwrap();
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
        Err(BaseError::Read { source, .. }) if source.is_cancelled()
    ));
    for (object, expected) in
        snapshot
            .objects()
            .iter()
            .zip(["pages/map", "pages/map", "pages", "."])
    {
        let cid = object.cid();
        editions.store.delete_object(cid).await.unwrap();
        assert!(matches!(
            Base::read(&local, &first).await,
            Err(BaseError::Read { path, source })
                if path == expected && source.cid() == Some(cid) && source.is_unavailable_locally()
        ));
        editions
            .store
            .put_object(cid, Arc::from(object.raw_bytes()))
            .await
            .unwrap();
    }
    assert!(editions.store.corrupt_stored_object(&first));
    assert!(matches!(
        Base::read(&local, &first).await,
        Err(BaseError::Read { path, source }) if path == "." && !source.is_unavailable_locally()
    ));
    assert!(editions.transport.recorded_calls().is_empty());
}

#[tokio::test(flavor = "current_thread")]
async fn a_cid_valid_directory_with_inconsistent_links_cannot_supply_a_base() {
    let editions = Editions::new();
    let raw = include_bytes!(
        "../../../../../spec/vectors/draft-directory-v0/malformed/link-mismatch.bin"
    );
    let cid = Cid::from_draft_sha256(raw);
    editions
        .store
        .put_object(&cid, Arc::from(raw.as_slice()))
        .await
        .unwrap();
    let saved = editions
        .host
        .commit_edition(
            vec![],
            ObjectRef::public(cid),
            "bad links",
            &CommitOptions::new(),
        )
        .await
        .unwrap();
    assert!(matches!(
        Base::read(&editions.host.local_reader(), saved.commit_ref.cid()).await,
        Err(BaseError::Invalid {
            path,
            source: EntityError::Object(ObjectError::LinkMismatch { .. }),
        }) if path == "."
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
    let saved = editions
        .save(&import_directory(&town).unwrap(), "first")
        .await;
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
    let empty = import_directory(&town).unwrap();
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
    let other = editions
        .save(&import_directory(&town).unwrap(), "wrong scope")
        .await;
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
    assert_eq!(
        fresh.revalidate(Base::empty()).unwrap(),
        import_directory(&town).unwrap()
    );
    let before = review();
    fs::rename(&town, dir.0.join("moved")).unwrap();
    fs::create_dir_all(town.join("pages")).unwrap();
    assert!(matches!(
        before.revalidate(Base::empty()),
        Err(Error::Changed(_))
    ));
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
        .set_len(STORE_BYTES + 1)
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
    let original = import_directory(&town).unwrap();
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
    assert_eq!(import_directory(&town).unwrap(), original);
    assert_eq!(fs::read_dir(dir.0.join("account")).unwrap().count(), 0);
}
