//! A child exits without unwinding SQLite or Rust owners, never with a production key.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Mutex;

use async_io::block_on;
use collective_storage::{
    GcRetention, LocalStore, LocalStoreError, MetadataNamespace, ProtectionError, StoreIdentity,
    StoreKeyProvider, StoreProtection, metadata_entry_bytes, pin_record_bytes,
};
use zeroize::Zeroizing;

use super::cuts::{EXIT, Effect, Event, Point, acknowledged, observe};
use super::tests::{LIMITS, object, with_account};
use super::{
    Custody, FsLocalStore, GenerationProvider, ObjectStore, PendingRotation, RetentionSource,
    Rotation, capacity, lock, retirement,
};
use crate::{PrivateDirectory, Result, SodiumProtection};

fn arm(point: u8, mut skip: u8, effect: Effect) -> impl Drop {
    let mut pending = Some(effect);
    observe(move |event| {
        if matches!(event, Event::Barrier(p) if p as u8 == point) {
            if skip == 0 {
                return pending.take();
            }
            skip -= 1;
        }
        None
    })
}

// Only disposable items cross this private socket. Notify the surviving
// parent synchronously at add/delete, not by unwinding the dying owner.
#[derive(Default)]
struct Fixture {
    items: Mutex<BTreeMap<StoreIdentity, Zeroizing<[u8; 32]>>>,
    changes: Option<UnixStream>,
}

impl Custody for Fixture {}

impl GenerationProvider for Fixture {
    fn require_absent(&self, id: StoreIdentity) -> Result<()> {
        if self.items.lock().unwrap().contains_key(&id) {
            return Err(ProtectionError::IncompleteCreation.into());
        }
        Ok(())
    }

    fn create_item(&self, id: StoreIdentity) -> Result<Box<dyn StoreProtection>> {
        self.require_absent(id)?;
        Ok(Box::new(SodiumProtection::provision_at(
            id,
            |id, key| {
                self.items
                    .lock()
                    .unwrap()
                    .insert(id, Zeroizing::new(*key.as_bytes()));
                if let Some(mut pipe) = self.changes.as_ref() {
                    pipe.write_all(&[1]).unwrap();
                    pipe.write_all(&id.generation).unwrap();
                    pipe.write_all(key.as_bytes()).unwrap();
                }
                Ok(())
            },
            || Ok(()),
        )?))
    }
}

impl StoreKeyProvider for Fixture {
    fn verify_uninitialized(&self) -> Result<()> {
        if !self.items.lock().unwrap().is_empty() {
            return Err(ProtectionError::IncompleteCreation.into());
        }
        Ok(())
    }

    fn provision(&self, previous: Option<StoreIdentity>) -> Result<Box<dyn StoreProtection>> {
        self.verify_uninitialized()?;
        assert!(previous.is_none());
        self.create_item(SodiumProtection::fresh_identity(previous)?)
    }

    fn unlock(&self, identity: StoreIdentity) -> Result<Box<dyn StoreProtection>> {
        Ok(Box::new(SodiumProtection::unlock(
            identity,
            |id, out| {
                let items = self.items.lock().unwrap();
                let key = items.get(&id).ok_or(ProtectionError::MissingKey)?;
                out.as_bytes_mut().copy_from_slice(&**key);
                Ok(())
            },
            || Ok(()),
        )?))
    }

    fn retire(&self, id: StoreIdentity) -> Result<()> {
        self.items.lock().unwrap().remove(&id);
        if let Some(mut pipe) = self.changes.as_ref() {
            pipe.write_all(&[0]).unwrap();
            pipe.write_all(&id.generation).unwrap();
        }
        Ok(())
    }
}

const NOTES: MetadataNamespace = MetadataNamespace::from_static("synthetic.notes");
const KEY: &[u8] = b"generated saved note key";
const BEFORE: &[u8] = b"first generated note";
const AFTER: &[u8] = b"second generated note";
const OLD: &[u8] = b"previous acknowledged object";
const NEW: &[u8] = b"next interrupted object";
const DISCARD: &[u8] = b"temporary cache entry";

struct Notes;

impl RetentionSource for Notes {
    fn metadata(&self, ns: &MetadataNamespace, _: &[u8], _: &[u8]) -> Result<Vec<GcRetention>> {
        assert_eq!(*ns, NOTES);
        Ok(Vec::new())
    }

    fn active(&self) -> Result<Vec<GcRetention>> {
        Ok(Vec::new())
    }
}

fn initial(account: &PrivateDirectory, provider: &Fixture) -> FsLocalStore {
    let store =
        FsLocalStore::new(ObjectStore::create_confirmed(account, provider, LIMITS).unwrap())
            .with_retention_source(Notes);
    let (old, raw) = object(OLD);
    let (discard, cache) = object(DISCARD);
    block_on(async {
        store.put_object(&old, raw).await.unwrap();
        store.pin_object(&old).await.unwrap();
        store.put_object(&discard, cache).await.unwrap();
        store
            .put_metadata(&NOTES, KEY, BEFORE.into())
            .await
            .unwrap();
        store
            .put_metadata(&NOTES, DISCARD, DISCARD.into())
            .await
            .unwrap();
        store.flush().await.unwrap();
    });
    store
}

fn stage(store: &dyn LocalStore) {
    let (new, raw) = object(NEW);
    let (discard, _) = object(DISCARD);
    block_on(async {
        store.delete_object(&discard).await.unwrap();
        store.delete_metadata(&NOTES, DISCARD).await.unwrap();
        store.put_object(&new, raw).await.unwrap();
        store.pin_object(&new).await.unwrap();
        store.put_metadata(&NOTES, KEY, AFTER.into()).await.unwrap();
        assert!(!store.is_object_durable(&new).await.unwrap());
        assert!(!store.is_object_durable(&discard).await.unwrap());
        assert!(!store.is_metadata_durable(&NOTES, KEY).await.unwrap());
        assert!(!store.is_metadata_durable(&NOTES, DISCARD).await.unwrap());
        assert!(store.storage_usage().await.unwrap().has_unflushed_changes);
    });
}

fn check(store: &FsLocalStore, committed: bool) {
    assert_eq!(
        store.checkpoint().unwrap().revision,
        if committed { 2 } else { 1 }
    );
    let (old, raw) = object(OLD);
    let (new, next) = object(NEW);
    let (discard, cache) = object(DISCARD);
    let note = if committed { AFTER } else { BEFORE };
    block_on(async {
        assert!(store.is_object_durable(&old).await.unwrap());
        assert_eq!(store.get_object(&old).await.unwrap(), raw);
        assert_eq!(store.is_object_durable(&new).await.unwrap(), committed);
        assert_eq!(store.is_object_durable(&discard).await.unwrap(), !committed);
        let (present, absent, bytes) = if committed {
            (&new, &discard, next)
        } else {
            (&discard, &new, cache)
        };
        assert_eq!(store.get_object(present).await.unwrap(), bytes);
        assert_eq!(
            store.get_object(absent).await,
            Err(LocalStoreError::UnavailableLocally)
        );
        assert_eq!(store.list_object_cids().await.unwrap().len(), 2);
        assert!(store.is_pinned(&old).await.unwrap());
        assert_eq!(store.is_pinned(&new).await.unwrap(), committed);
        assert_eq!(
            store.pinned_cids().await.unwrap().len(),
            1 + usize::from(committed)
        );
        assert!(store.is_metadata_durable(&NOTES, KEY).await.unwrap());
        assert_eq!(
            store.get_metadata(&NOTES, KEY).await.unwrap().as_deref(),
            Some(note)
        );
        assert_eq!(
            store.is_metadata_durable(&NOTES, DISCARD).await.unwrap(),
            !committed
        );
        let usage = store.storage_usage().await.unwrap();
        let expected = (raw.len() + bytes.len()) as u64
            + pin_record_bytes(&old)
            + metadata_entry_bytes(&NOTES, KEY, note).unwrap()
            + if committed {
                pin_record_bytes(&new)
            } else {
                metadata_entry_bytes(&NOTES, DISCARD, DISCARD).unwrap()
            };
        assert_eq!(
            (usage.live_bytes(), usage.durable_bytes()),
            (expected, expected)
        );
        assert_eq!(usage.volatile_bytes(), 0);
        assert!(usage.is_within_budget() && !usage.has_unflushed_changes);
    });
}

fn scan(path: &Path) {
    let (old, _) = object(OLD);
    let (new, _) = object(NEW);
    for file in fs::read_dir(path).unwrap() {
        let file = file.unwrap();
        let mut bytes = file.file_name().as_encoded_bytes().to_vec();
        bytes.extend(fs::read(file.path()).unwrap());
        for mark in [
            OLD,
            NEW,
            DISCARD,
            KEY,
            BEFORE,
            AFTER,
            old.digest(),
            new.digest(),
            old.as_canonical_bytes(),
            old.to_text().as_bytes(),
            NOTES.as_str().as_bytes(),
        ] {
            assert!(!bytes.windows(mark.len()).any(|w| w == mark));
        }
    }
}

fn scan_key(path: &Path, key: &[u8; 32]) {
    use std::fmt::Write;
    let mut hex = Zeroizing::new(String::with_capacity(64));
    for byte in key {
        write!(hex, "{byte:02x}").unwrap();
    }
    for entry in fs::read_dir(path).unwrap() {
        let file = entry.unwrap();
        let mut image = file.file_name().as_encoded_bytes().to_vec();
        image.extend(fs::read(file.path()).unwrap());
        for mark in [key.as_slice(), hex.as_bytes()] {
            let contains = |bytes: &[u8]| bytes.windows(mark.len()).any(|w| w == mark);
            assert!(contains(mark));
            assert!(!contains(&image));
        }
    }
}

fn reopen(account: &PrivateDirectory, provider: &Fixture, committed: bool) {
    let store = FsLocalStore::new(ObjectStore::open(account, provider).unwrap());
    check(&store, committed);
    let dir = account.open_dir(super::STORE).unwrap();
    assert!(capacity::allocated(&dir).unwrap() <= LIMITS.disk.budget_bytes());
}

const FLUSH: u8 = 1;
const RECOVER: u8 = 2;
const CONTEND: u8 = 3;
const SWEEP: u8 = 4;
const ROTATE: u8 = 5;
const RETIRE: u8 = 6;

fn child(path: &Path, provider: &Fixture, operation: u8, point: Point, skip: u8) {
    let (mut pipe, other) = UnixStream::pair().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "objects::fault::interrupted_owner", "--ignored"])
        .current_dir(path.parent().unwrap())
        .stdin(Stdio::from(OwnedFd::from(other)))
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut items = provider.items.lock().unwrap();
    assert_eq!(items.len(), 1);
    let (&id, key) = items.first_key_value().unwrap();
    pipe.write_all(&[operation, point as u8, skip]).unwrap();
    pipe.write_all(&id.store).unwrap();
    pipe.write_all(&id.generation).unwrap();
    pipe.write_all(&**key).unwrap();
    assert_eq!(child.wait().unwrap().code(), Some(EXIT), "missed {point:?}");
    let mut action = [0];
    while pipe.read(&mut action).unwrap() != 0 {
        let mut changed = id;
        pipe.read_exact(&mut changed.generation).unwrap();
        match action[0] {
            1 => {
                let mut key = Zeroizing::new([0; 32]);
                pipe.read_exact(&mut *key).unwrap();
                assert!(items.insert(changed, key).is_none());
            }
            0 => assert!(items.remove(&changed).is_some()),
            _ => panic!("unexpected fixture operation"),
        }
    }
}

#[test]
#[ignore = "started by the parent with an isolated account and a private pipe"]
fn interrupted_owner() {
    let mut input = UnixStream::from(std::io::stdin().as_fd().try_clone_to_owned().unwrap());
    let mut control = [0; 3];
    input.read_exact(&mut control).unwrap();
    let [operation, point, skip] = control;
    let mut id = StoreIdentity {
        format_version: crate::keys::VERSION,
        store: [0; 16],
        generation: [0; 16],
    };
    let mut key = Zeroizing::new([0; 32]);
    input.read_exact(&mut id.store).unwrap();
    input.read_exact(&mut id.generation).unwrap();
    input.read_exact(&mut *key).unwrap();
    let provider = Fixture {
        items: Mutex::new(BTreeMap::from([(id, key)])),
        changes: Some(input),
    };
    let path = std::env::current_dir().unwrap();
    let account = PrivateDirectory::anchor(&path, &File::open(&path).unwrap()).unwrap();
    match operation {
        CONTEND => {
            assert_eq!(
                ObjectStore::open(&account, &provider).err(),
                Some(LocalStoreError::Busy)
            );
            std::process::exit(EXIT);
        }
        RECOVER => {
            let _cut = arm(point, skip, Effect::Exit);
            ObjectStore::open(&account, &provider).unwrap();
        }
        ROTATE | RETIRE => {
            let store = FsLocalStore::new(ObjectStore::open(&account, &provider).unwrap());
            let _cut = arm(point, skip, Effect::Exit);
            if operation == ROTATE {
                store.rotate(&provider).unwrap();
            } else {
                store.retire(&provider).unwrap();
            }
        }
        FLUSH | SWEEP => {
            let store = FsLocalStore::new(ObjectStore::open(&account, &provider).unwrap())
                .with_retention_source(Notes);
            if operation == SWEEP {
                let _cut = arm(point, skip, Effect::Exit);
                store.collect_garbage().unwrap();
                acknowledged().unwrap();
            } else {
                stage(&store);
                let _cut = arm(point, skip, Effect::Exit);
                block_on(store.flush()).unwrap();
                acknowledged().unwrap();
            }
        }
        _ => panic!("invalid operation"),
    }
    panic!("missed crash cut");
}

#[test]
fn interrupted_writes_select_exactly_the_engine_decision() {
    use Point::*;
    for (point, skip, committed) in [
        (BeforeWrite, 0, false),
        (AfterRows, 0, false),
        (AfterWrite, 0, false),
        (BeforeMarkerWrite, 0, false),
        (AfterMarkerWrite, 0, false),
        (AfterMarkerSync, 0, false),
        (BeforeDirectorySync, 1, false),
        (BeforeRename, 0, false),
        (AfterRename, 0, false),
        (AfterRenameSync, 0, false),
        (BeforeCommit, 0, false),
        (AfterCommit, 0, true),
        (BeforeWalSync, 0, true),
        (AfterWalSync, 0, true),
        (AfterDirectorySync, 2, true),
        (BeforeCheckpoint, 0, true),
        (AfterCheckpoint, 0, true),
        (AfterDataSync, 0, true),
        (AfterTruncate, 0, true),
        (BeforeStableMarker, 0, true),
        (BeforeRename, 1, true),
        (AfterRename, 1, true),
        (AfterStableMarker, 0, true),
        (Acknowledged, 0, true),
    ] {
        with_account(|account, path| {
            let provider = Fixture::default();
            drop(initial(account, &provider));
            child(path, &provider, FLUSH, point, skip);
            scan(path);
            reopen(account, &provider, committed);
            scan(path);
        });
    }
}

#[test]
fn interrupted_first_rotation_selects_only_the_header_and_retries_cleanup_only() {
    use PendingRotation::*;
    use Point::*;
    for (point, skip, selected, count) in [
        (BeforeKeyCreation, 0, OriginalSelected, 1),
        (AfterKeyCreation, 0, OriginalSelected, 2),
        (BeforeWalSync, 0, OriginalSelected, 2),
        (BeforeGenerationSwitch, 0, OriginalSelected, 2),
        (BeforeRename, 1, OriginalSelected, 2),
        (AfterRename, 1, ReplacementSelected, 2),
        (AfterGenerationSwitch, 0, ReplacementSelected, 2),
        (BeforeKeyDeletion, 0, ReplacementSelected, 2),
        (AfterKeyDeletion, 0, ReplacementSelected, 1),
    ] {
        with_account(|account, path| {
            let provider = Fixture::default();
            let first = initial(account, &provider).checkpoint().unwrap();
            let old_key = provider.items.lock().unwrap()[&first.identity].clone();
            let original = fs::read(path.join("head")).unwrap();
            reopen(account, &provider, false);
            assert_eq!(fs::read(path.join("head")).unwrap(), original);
            child(path, &provider, ROTATE, point, skip);
            // Cold files and WAL before *any* restart or cleanup.
            scan(path);
            scan_key(path, &old_key);
            let head = fs::read(path.join("head")).unwrap();
            assert_eq!(head[..4], 2_u32.to_be_bytes());
            {
                let items = provider.items.lock().unwrap();
                assert_eq!(items.len(), count);
                for (id, key) in items.iter() {
                    scan_key(path, key);
                    if id != &first.identity {
                        assert!(**key != *old_key);
                    }
                }
            }
            let open = || FsLocalStore::new(ObjectStore::open(account, &provider).unwrap());
            let store = open();
            let current = store.checkpoint().unwrap();
            assert_eq!(current.identity.store, first.identity.store);
            assert_eq!(current == first, selected == OriginalSelected);
            assert_eq!(store.pending_rotation().unwrap(), Some(selected));
            check(&store, false);
            drop(store);
            assert_eq!(fs::read(path.join("head")).unwrap(), head);
            assert_eq!(provider.items.lock().unwrap().len(), count);
            if point == AfterGenerationSwitch {
                let legacy = fs::read(path.join("data")).unwrap();
                let name = format!("{:032x}", u128::from_be_bytes(current.identity.generation));
                let selected_image = fs::read(path.join(&name)).unwrap();
                fs::write(path.join(&name), &legacy).unwrap();
                assert!(ObjectStore::open(account, &provider).is_err());
                assert_eq!(fs::read(path.join("data")).unwrap(), legacy);
                assert_eq!(fs::read(path.join("head")).unwrap(), head);
                fs::write(path.join(name), selected_image).unwrap();
                let key = provider
                    .items
                    .lock()
                    .unwrap()
                    .remove(&current.identity)
                    .unwrap();
                assert_eq!(
                    ObjectStore::open(account, &provider).err(),
                    Some(ProtectionError::MissingKey.into())
                );
                assert!(path.join("data").exists());
                provider.items.lock().unwrap().insert(current.identity, key);
            }
            let store = open();
            assert_eq!(
                store.rotate(&provider).unwrap(),
                Rotation::Cleaned(selected)
            );
            assert_eq!(store.pending_rotation().unwrap(), None);
            assert_eq!(store.checkpoint().unwrap(), current);
            assert_eq!(provider.items.lock().unwrap().len(), 1);
            assert_eq!(fs::read_dir(path).unwrap().count(), 3);
            assert_eq!(path.join("data").exists(), selected == OriginalSelected);
            drop(store);
            check(&open(), false);
        });
    }
}

#[test]
fn retirement_handles_both_generations_but_never_removes_unrecognized_files() {
    with_account(|account, path| {
        let provider = Fixture::default();
        drop(initial(account, &provider));
        child(path, &provider, ROTATE, Point::AfterGenerationSwitch, 0);
        let open = || FsLocalStore::new(ObjectStore::open(account, &provider).unwrap());
        let dir = account.open_dir(super::STORE).unwrap();
        let foreign = dir.create_file("unrelated").unwrap();
        assert!(open().retire(&provider).is_err());
        assert_eq!(provider.items.lock().unwrap().len(), 2);
        dir.recheck_file("unrelated", &foreign).unwrap();
        super::remove(&dir, "unrelated", &foreign).unwrap();
        open().retire(&provider).unwrap();
        assert!(account.is_empty().unwrap());
        provider.verify_uninitialized().unwrap();
    });
}

#[test]
fn interrupted_retirement_is_blocked_until_explicit_completion_even_after_key_loss() {
    use Point::*;
    for (point, skip) in [
        (RetirementStarted, 0),
        (AfterUnlink, 0),
        (BeforeRename, 0),
        (FinalKeyOnly, 0),
        (AfterKeyDeletion, 0),
        (AfterUnlink, 2),
    ] {
        with_account(|account, path| {
            let provider = Fixture::default();
            drop(initial(account, &provider));
            child(path, &provider, RETIRE, point, skip);
            let retiring = path.with_file_name("retiring");
            scan(&retiring);
            assert!(retirement::pending(account).unwrap());
            assert!(ObjectStore::open(account, &provider).is_err());
            assert!(ObjectStore::create_confirmed(account, &provider, LIMITS).is_err());
            if point == AfterKeyDeletion {
                let marker = retiring.join("head");
                let original = fs::read(&marker).unwrap();
                let mut damaged = original.clone();
                damaged[12] ^= 1;
                fs::write(&marker, damaged).unwrap();
                assert!(retirement::finish(lock(account).unwrap(), &provider).is_err());
                fs::write(marker, original).unwrap();
            }
            retirement::finish(lock(account).unwrap(), &provider).unwrap();
            assert!(account.is_empty().unwrap());
            provider.verify_uninitialized().unwrap();
        });
    }
}

#[test]
fn recovery_can_crash_again_without_promoting_a_copy_or_losing_a_pin() {
    use Point::*;
    for point in [
        BeforeCopyWrite,
        AfterCopyWrite,
        BeforeReplay,
        AfterReplay,
        AfterVerify,
        BeforeUnlink,
        AfterUnlink,
        BeforeLiveReplay,
        AfterLiveReplay,
        AfterCheckpoint,
        AfterTruncate,
        BeforeRecoveryMarker,
        AfterRename,
        AfterRecoveryMarker,
    ] {
        with_account(|account, path| {
            let provider = Fixture::default();
            drop(initial(account, &provider));
            child(path, &provider, FLUSH, AfterCommit, 0);
            let wal = fs::read(path.join("data-wal")).unwrap();
            assert!(!wal.is_empty());
            child(path, &provider, RECOVER, point, 0);
            scan(path);
            if matches!(
                point,
                BeforeReplay | AfterReplay | AfterVerify | BeforeLiveReplay
            ) {
                assert_eq!(fs::read(path.join("data-wal")).unwrap(), wal);
            }
            reopen(account, &provider, true);
            reopen(account, &provider, true);
            assert_eq!(fs::read_dir(path).unwrap().count(), 3);
        });
    }
}

#[test]
fn a_crash_during_reclamation_keeps_the_whole_inventory_or_the_whole_sweep() {
    for (point, swept) in [
        (Point::AfterMark, false),
        (Point::VacuumPage, false),
        (Point::BeforeCommit, false),
        (Point::AfterCommit, true),
        (Point::AfterTruncate, true),
    ] {
        with_account(|account, path| {
            let provider = Fixture::default();
            let store = initial(account, &provider);
            let (large, data) = object(&vec![8; 128 * 1024]);
            let (discard, cached) = object(DISCARD);
            let (old, retained) = object(OLD);
            block_on(store.put_object(&large, data.clone())).unwrap();
            block_on(store.flush()).unwrap();
            let before = block_on(store.storage_usage()).unwrap();
            drop(store);

            child(path, &provider, SWEEP, point, 0);
            scan(path);
            let store = FsLocalStore::new(ObjectStore::open(account, &provider).unwrap());
            assert_eq!(block_on(store.get_object(&old)).unwrap(), retained);
            assert!(block_on(store.is_pinned(&old)).unwrap());
            assert_eq!(block_on(store.is_object_durable(&discard)).unwrap(), !swept);
            assert_eq!(block_on(store.is_object_durable(&large)).unwrap(), !swept);
            let after = block_on(store.storage_usage()).unwrap();
            let reclaimed = if swept {
                (data.len() + cached.len()) as u64
            } else {
                0
            };
            assert_eq!(before.durable_bytes() - after.durable_bytes(), reclaimed);
            assert_eq!(after.live_bytes(), after.durable_bytes());
        });
    }
}

#[test]
fn a_contender_cannot_inspect_an_open_store_or_recover_it() {
    with_account(|account, path| {
        let provider = Fixture::default();
        let owner = initial(account, &provider);
        stage(&owner);
        child(path, &provider, CONTEND, Point::BeforeReplay, 0);
        block_on(owner.flush()).unwrap();
        drop(owner);
        reopen(account, &provider, true);
    });
}

#[test]
fn cancellation_and_uncertain_barriers_fence_writes_and_sweeps() {
    for (point, committed) in [
        (None, false),
        (Some(Point::AfterMarkerSync), false),
        (Some(Point::BeforeCommit), false),
        (Some(Point::BeforeWalSync), true),
        (Some(Point::AfterCheckpoint), true),
        (Some(Point::AfterStableMarker), true),
    ] {
        with_account(|account, _| {
            let provider = Fixture::default();
            let store = initial(account, &provider);
            stage(&store);
            if let Some(point) = point {
                let _cut = arm(point as u8, 0, Effect::Io);
                assert_eq!(
                    block_on(store.flush()),
                    Err(LocalStoreError::OutcomeUnknown)
                );
            } else {
                drop(store.flush());
            }
            let (old, _) = object(OLD);
            assert_eq!(
                block_on(store.unpin_object(&old)),
                Err(LocalStoreError::OutcomeUnknown)
            );
            assert_eq!(
                block_on(store.flush()),
                Err(LocalStoreError::OutcomeUnknown)
            );
            assert_eq!(
                store.collect_garbage(),
                Err(LocalStoreError::OutcomeUnknown)
            );
            reopen(account, &provider, committed);
        });
    }
}

#[test]
fn known_rollback_never_leaks_an_abandoned_batch_to_another_flush() {
    for effect in [Effect::Io, Effect::Full] {
        with_account(|account, _| {
            let provider = Fixture::default();
            let store = initial(account, &provider);
            stage(&store);
            let _cut = arm(Point::AfterRows as u8, 0, effect);
            let error = block_on(store.flush()).unwrap_err();
            match effect {
                Effect::Full => {
                    assert!(error.is_capacity_exceeded());
                    block_on(store.flush()).unwrap();
                    check(&store, false);
                }
                _ => {
                    assert!(error.is_io());
                    assert!(block_on(store.flush()).is_err());
                }
            }
            drop(store);
            reopen(account, &provider, false);
        });
    }
}

#[test]
fn short_wal_and_half_checkpoint_follow_sqlite_not_the_pending_header() {
    for checkpoint in [false, true] {
        with_account(|account, path| {
            let provider = Fixture::default();
            drop(initial(account, &provider));
            child(path, &provider, FLUSH, Point::AfterCommit, 0);
            let log = path.join("data-wal");
            let wal = fs::read(&log).unwrap();
            let page = capacity::PAGE_SIZE as usize;
            let frame = &wal[32..][..24 + page];
            if checkpoint {
                // Lose the process midway through copying a committed frame.
                let number = u32::from_be_bytes(*frame.first_chunk().unwrap()) as usize;
                let offset = (number - 1) * page;
                let data = path.join("data");
                let mut image = fs::read(&data).unwrap();
                image.resize(image.len().max(offset + page / 2), 0);
                image[offset..offset + page / 2].copy_from_slice(&frame[24..24 + page / 2]);
                fs::write(data, image).unwrap();
            } else {
                // Before any complete commit frame, only the old state won.
                fs::write(log, &wal[..32 + 24 + page / 2]).unwrap();
            }
            child(path, &provider, RECOVER, Point::BeforeRecoveryMarker, 0);
            reopen(account, &provider, checkpoint);
        });
    }
}

#[test]
fn an_older_authentic_image_or_the_wrong_length_cannot_supersede_an_acknowledgement() {
    with_account(|account, path| {
        let provider = Fixture::default();
        let store = initial(account, &provider);
        let data = path.join("data");
        let old = fs::read(&data).unwrap();
        stage(&store);
        block_on(store.flush()).unwrap();
        drop(store);
        let saved = fs::read(&data).unwrap();
        let head = fs::read(path.join("head")).unwrap();
        let mut extended = saved.clone();
        extended.push(0);
        for suspect in [old, extended] {
            fs::write(&data, &suspect).unwrap();
            for _ in 0..2 {
                assert_eq!(
                    ObjectStore::open(account, &provider).err(),
                    Some(LocalStoreError::OutcomeUnknown)
                );
                assert_eq!(fs::read(&data).unwrap(), suspect);
                assert_eq!(fs::read(path.join("head")).unwrap(), head);
                assert!(fs::read(path.join("data-wal")).unwrap().is_empty());
            }
        }
        fs::write(data, saved).unwrap();
        reopen(account, &provider, true);
    });
}

#[test]
fn interrupted_first_use_preserves_one_sided_state_instead_of_provisioning_again() {
    for point in [
        Point::BeforeCreateDirectory,
        Point::AfterCreateDirectory,
        Point::AfterMarkerWrite,
    ] {
        with_account(|account, path| {
            let provider = Fixture::default();
            let _cut = arm(point as u8, 0, Effect::Io);
            assert!(ObjectStore::create_confirmed(account, &provider, LIMITS).is_err());
            assert!(!path.join("head").exists());
            assert!(provider.verify_uninitialized().is_err());
            assert!(ObjectStore::open(account, &provider).is_err());
            assert!(ObjectStore::create_confirmed(account, &provider, LIMITS).is_err());
        });
    }
}
