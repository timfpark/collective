//! Thread-local cuts exist only in this crate's test harness. A child exits
//! without unwinding SQLite or Rust owners, never with a production key.

use std::cell::Cell;
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Mutex;

use async_io::block_on;
use collective_storage::{
    GcRetention, LocalStore, LocalStoreError, MetadataNamespace, ProtectionError, StoreIdentity,
    StoreKeyProvider, StoreProtection, metadata_entry_bytes, pin_record_bytes,
};
use zeroize::Zeroizing;

use super::tests::{LIMITS, object, with_account};
use super::{Custody, FsLocalStore, ObjectStore, RetentionSource, capacity};
use crate::{PrivateDirectory, Result, SodiumProtection};

#[derive(Clone, Copy, Debug)]
#[repr(u8)]
pub(super) enum Point {
    BeforeCreateDirectory,
    AfterCreateDirectory,
    BeforeDirectorySync,
    AfterDirectorySync,
    BeforeUnlink,
    AfterUnlink,
    BeforeWrite,
    AfterRows,
    AfterWrite,
    BeforeMarkerWrite,
    AfterMarkerWrite,
    AfterMarkerSync,
    BeforeRename,
    AfterRename,
    AfterRenameSync,
    BeforeCommit,
    AfterCommit,
    BeforeWalSync,
    AfterWalSync,
    BeforeCheckpoint,
    AfterCheckpoint,
    AfterDataSync,
    AfterTruncate,
    BeforeStableMarker,
    AfterStableMarker,
    BeforeCopyWrite,
    AfterCopyWrite,
    BeforeReplay,
    AfterReplay,
    AfterVerify,
    BeforeLiveReplay,
    AfterLiveReplay,
    BeforeRecoveryMarker,
    AfterRecoveryMarker,
    AfterMark,
    VacuumPage,
    Acknowledged,
}

#[derive(Clone, Copy)]
enum Effect {
    Io,
    Full,
    Exit,
}

thread_local! {
    static CUT: Cell<Option<(u8, u8, Effect)>> = const { Cell::new(None) };
}

const EXIT: i32 = 72;

pub(super) fn hit(point: Point) -> Result<()> {
    let Some((event, skip, effect)) = CUT.get() else {
        return Ok(());
    };
    if event != point as u8 {
        return Ok(());
    }
    if skip > 0 {
        CUT.set(Some((event, skip - 1, effect)));
        return Ok(());
    }
    CUT.set(None);
    match effect {
        Effect::Io => Err(LocalStoreError::Io("injected interruption".into())),
        Effect::Full => Err(capacity::full(1)),
        Effect::Exit => std::process::exit(EXIT),
    }
}

// A disposable provider for a single generated account. Only its synthetic
// item crosses the parent's private pipe; never put it in argv or on disk.
#[derive(Default)]
struct Fixture(Mutex<Option<(StoreIdentity, Zeroizing<[u8; 32]>)>>);

impl Custody for Fixture {}

impl StoreKeyProvider for Fixture {
    fn verify_uninitialized(&self) -> Result<()> {
        if self.0.lock().unwrap().is_some() {
            return Err(ProtectionError::IncompleteCreation.into());
        }
        Ok(())
    }

    fn provision(&self, previous: Option<StoreIdentity>) -> Result<Box<dyn StoreProtection>> {
        self.verify_uninitialized()?;
        assert!(previous.is_none());
        Ok(Box::new(SodiumProtection::provision(
            None,
            |id, key| {
                *self.0.lock().unwrap() = Some((id, Zeroizing::new(*key.as_bytes())));
                Ok(())
            },
            || Ok(()),
        )?))
    }

    fn unlock(&self, identity: StoreIdentity) -> Result<Box<dyn StoreProtection>> {
        Ok(Box::new(SodiumProtection::unlock(
            identity,
            |id, out| {
                let item = self.0.lock().unwrap();
                let (_, key) = item
                    .as_ref()
                    .filter(|(expected, _)| *expected == id)
                    .ok_or(ProtectionError::MissingKey)?;
                out.as_bytes_mut().copy_from_slice(&**key);
                Ok(())
            },
            || Ok(()),
        )?))
    }

    fn retire(&self, _: StoreIdentity) -> Result<()> {
        Err(ProtectionError::Denied.into())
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
        let bytes = fs::read(file.unwrap().path()).unwrap();
        for mark in [
            OLD,
            NEW,
            DISCARD,
            KEY,
            BEFORE,
            AFTER,
            old.digest(),
            new.digest(),
        ] {
            assert!(!bytes.windows(mark.len()).any(|w| w == mark));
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

fn child(path: &Path, provider: &Fixture, operation: u8, point: Point, skip: u8) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "objects::fault::interrupted_owner", "--ignored"])
        .current_dir(path.parent().unwrap())
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    input.write_all(&[operation, point as u8, skip]).unwrap();
    {
        let item = provider.0.lock().unwrap();
        let (id, key) = item.as_ref().unwrap();
        input.write_all(&id.store).unwrap();
        input.write_all(&id.generation).unwrap();
        input.write_all(&**key).unwrap();
    }
    drop(input);
    assert_eq!(child.wait().unwrap().code(), Some(EXIT), "missed {point:?}");
}

#[test]
#[ignore = "started by the parent with an isolated account and a private pipe"]
fn interrupted_owner() {
    let mut input = std::io::stdin().lock();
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
    let provider = Fixture(Mutex::new(Some((id, key))));
    let path = std::env::current_dir().unwrap();
    let account = PrivateDirectory::anchor(&path, &File::open(&path).unwrap()).unwrap();
    let arm = || CUT.set(Some((point, skip, Effect::Exit)));
    match operation {
        CONTEND => {
            assert_eq!(
                ObjectStore::open(&account, &provider).err(),
                Some(LocalStoreError::Busy)
            );
            std::process::exit(EXIT);
        }
        RECOVER => {
            arm();
            ObjectStore::open(&account, &provider).unwrap();
        }
        FLUSH | SWEEP => {
            let store = FsLocalStore::new(ObjectStore::open(&account, &provider).unwrap())
                .with_retention_source(Notes);
            if operation == SWEEP {
                arm();
                store.collect_garbage().unwrap();
            } else {
                stage(&store);
                arm();
                block_on(store.flush()).unwrap();
            }
            hit(Point::Acknowledged).unwrap();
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
                CUT.set(Some((point as u8, 0, Effect::Io)));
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
            CUT.set(Some((Point::AfterRows as u8, 0, effect)));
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
            CUT.set(Some((point as u8, 0, Effect::Io)));
            assert!(ObjectStore::create_confirmed(account, &provider, LIMITS).is_err());
            assert!(!path.join("head").exists());
            assert!(provider.verify_uninitialized().is_err());
            assert!(ObjectStore::open(account, &provider).is_err());
            assert!(ObjectStore::create_confirmed(account, &provider, LIMITS).is_err());
        });
    }
}
