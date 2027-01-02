//! The temporary supervisor directory contains a private account and two
//! ordinary, identical trees. Only the supervisor creates or removes them.

mod scaling;

use std::fs;
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::symlink;
use std::os::unix::net::UnixStream;

use collective_host::{
    LOCAL_COMMITS_NAMESPACE, PendingLocalCommitTip, decode_pending_local_commit_tip,
};
use collective_object::{
    Cid, Commit, CommitBounds, CommitParentRef, CompressionCodec, EncodedObject, FormatPolicy,
    ObjectBounds, ObjectRef, WriteEncryption, encode_commit_object,
};
use collective_runtime::RngSource;
use collective_storage::{GcRetention, LocalStore, LocalStoreError, MetadataNamespace, RecordKey};
use collective_storage_fs::parity_harness::{
    Damage, DisposableProvider, EXIT, Effect, Event, Fingerprint, Point, Row, observe,
};
use collective_storage_fs::{FsLocalStore, Limits, RetentionSource};
use collective_working_folder::catalog::{EDITIONS, FOLDERS};
use collective_working_folder::{
    Catalog, Directory, Error, FolderKey, SaveMutations, metadata_retention,
};
use serde::{Deserialize, Serialize};

use super::super::account::{Account, DISK, disposable};
use super::super::{Failure, Result, Scanner, Trace, disk_supported, require};
use super::{Job, Worker, byte};

const EXCLUDED: &str = "private-draft-note";
const FIRST: [u8; 16] = [0x71; 16];
const SECOND: [u8; 16] = [0x32; 16];

impl From<Error> for Failure {
    fn from(error: Error) -> Self {
        match error {
            Error::Storage(error) => error.into(),
            _ => Self::Check("working-folder catalog"),
        }
    }
}

struct Claims;

impl RetentionSource for Claims {
    fn metadata(
        &self,
        ns: &MetadataNamespace,
        key: &[u8],
        value: &[u8],
    ) -> Result<Vec<GcRetention>, LocalStoreError> {
        metadata_retention(ns, key, value)
    }

    fn active(&self) -> Result<Vec<GcRetention>, LocalStoreError> {
        Ok(Vec::new())
    }
}

fn private_account(root: &Account) -> Result<Account> {
    Ok(Account {
        dir: root.dir.open_dir("account")?,
        path: root.path.join("account"),
    })
}

fn setup(root: &Account) -> Result<(Account, DisposableProvider)> {
    root.dir.create_dir("account")?;
    let account = private_account(root)?;
    let keys = DisposableProvider::default();
    drop(keys.create_confirmed(&account.dir, Limits::new(16 << 10, DISK))?);
    for tree in ["town", "copy"] {
        let path = root.path.join(tree);
        fs::create_dir_all(path.join("pages"))?;
        fs::write(path.join("pages/year"), b"1890")?;
        fs::write(path.join(".collective"), b"root=../account\nexclude=pages")?;
    }
    Ok((account, keys))
}

fn open(account: &Account, keys: &DisposableProvider) -> Result<FsLocalStore> {
    Ok(keys.open(&account.dir)?.with_retention_source(Claims))
}

async fn register(
    account: &Account,
    store: &mut FsLocalStore,
    caller: Directory,
) -> Result<FolderKey, Error> {
    let mut rng = collective_tokio::os_rng_source()
        .map_err(|_| collective_storage::ProtectionError::EntropyUnavailable)
        .map_err(LocalStoreError::from)?
        .crypto_stream("folder registration");
    Catalog::register(&account.path, store, caller, &[EXCLUDED], &mut rng).await
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Task {
    Before,
    After,
    Hold,
    Contend,
    Nested,
    Damaged,
    Measure,
}

impl Task {
    pub(super) fn relative_dir(self) -> &'static str {
        match self {
            Self::Nested | Self::Contend => "town/pages",
            Self::Damaged => "",
            Self::Measure => "folder-0",
            _ => "town",
        }
    }

    pub(super) async fn run(
        self,
        root: &Account,
        keys: &DisposableProvider,
        trace: &Trace,
        mut pipe: UnixStream,
    ) -> Result {
        let account = private_account(root)?;
        let open = || keys.open(&account.dir);
        match self {
            Self::Measure => return scaling::trial(&account, keys, pipe).await,
            Self::Contend => require(
                open().err() == Some(LocalStoreError::Busy) && keys.attempts() == (0, 0),
                "competing registration passed account lock",
            )?,
            Self::Damaged => require(
                open().is_err_and(|e| e.is_corrupt_local_data()),
                "damaged label treated as unavailable",
            )?,
            Self::Nested => {
                let mut store = open()?.with_retention_source(Claims);
                let caller = Directory::current()?;
                let view = Catalog::open(&account.path, &store).await?;
                let folder = view.registry().require(&caller)?;
                require(
                    folder.root() == root.path.join("town")
                        && folder.relative_dir == "pages"
                        && folder.exclusions() == [EXCLUDED]
                        && !folder.is_excluded("pages/year")?,
                    "reopened different folder scope",
                )?;
                require(
                    matches!(
                        register(&account, &mut store, Directory::current()?).await,
                        Err(Error::Overlap { .. })
                    ),
                    "overlapping registration after restart",
                )?;
                let history = view.history(&caller)?;
                let other = view.history(&Directory::open(&root.path.join("copy"))?)?;
                let first = commit(&trace.old, None)?;
                let second = commit(&trace.new, Some(first.cid()))?;
                require(
                    history.key() != other.key()
                        && history.edition(1)? == first.cid()
                        && history.edition(2) == Err(LocalStoreError::UnavailableLocally)
                        && history.edition(3)? == second.cid()
                        && history.next_number()? == 4
                        && history
                            .receipts()
                            .map(|row| row.operation)
                            .eq([FIRST, SECOND])
                        && other.edition(1)? == first.cid()
                        && other.next_number()? == 2,
                    "edition labels changed",
                )?;
                for (history, expected) in [(history, second.cid()), (other, first.cid())] {
                    let raw = store
                        .get_metadata(&LOCAL_COMMITS_NAMESPACE, history.key().as_bytes())
                        .await?
                        .ok_or(Failure::Check("missing folder tip"))?;
                    require(
                        decode_pending_local_commit_tip(&raw)?
                            == PendingLocalCommitTip::new(expected.clone(), None)
                            && history
                                .saved_base()
                                .is_some_and(|base| &base.commit == expected),
                        "host tip and saved base diverged",
                    )?;
                }
                require(
                    store.pinned_cids().await?
                        == [first.cid().clone(), second.cid().clone()].into()
                        && store
                            .list_metadata_keys(&MetadataNamespace::COLLECTION_HEADS)
                            .await?
                            .is_empty()
                        && store
                            .list_metadata_keys(&MetadataNamespace::COLLECTION_PETNAMES)
                            .await?
                            .is_empty(),
                    "pins or non-folder state changed",
                )?;
                store.collect_garbage()?;
                require(
                    !store.contains_object(&trace.extra).await?,
                    "orphan survived GC",
                )?;
                for cid in [&trace.old, &trace.new, &trace.shared] {
                    require(
                        store.get_object(cid).await? == trace.raw[cid],
                        "lost edition data",
                    )?;
                }
                pipe.write_all(history.key().as_bytes())?;
            }
            Self::Before | Self::After | Self::Hold => {
                let mut store = open()?.with_retention_source(Claims);
                let mut channel = pipe.try_clone()?;
                let _guard = observe(move |event| {
                    if let Event::Barrier(point) = event {
                        match (self, point) {
                            (Self::Before, Point::BeforeCommit)
                            | (Self::After, Point::AfterCommit) => {
                                return Some(Effect::Exit);
                            }
                            (Self::Hold, Point::BeforeCommit) => {
                                channel.write_all(b"R").expect("registration ready");
                                assert_eq!(byte(&mut channel).unwrap(), b'+');
                            }
                            _ => {}
                        }
                    }
                    None
                });
                register(&account, &mut store, Directory::current()?).await?;
                require(self == Self::Hold, "missed registration cut")?;
            }
        }
        pipe.write_all(b"+")?;
        Ok(())
    }
}

#[tokio::test]
#[ignore = "only the supervisor supplies a private fixture and disposable provider"]
async fn child() -> Result {
    super::worker().await
}

fn success(mut worker: Worker) -> Result {
    require(byte(&mut worker.pipe)? == b'+', "missing catalog result")?;
    worker.finish(Some(0))
}

#[tokio::test]
async fn registration_is_exclusive_and_rechecks_all_locations() -> Result {
    if !disk_supported().await? {
        return Ok(());
    }
    disposable(async |root| {
        let (account, keys) = setup(root)?;
        let mut winner = Worker::start(root, &keys, Job::Catalog(Task::Hold))?;
        require(byte(&mut winner.pipe)? == b'R', "registration never reached commit")?;
        success(Worker::start(root, &keys, Job::Catalog(Task::Contend))?)?;
        winner.pipe.write_all(b"+")?;
        success(winner)?;

        let town = root.path.join("town");
        let moved = root.path.join("moved");
        fs::rename(&town, &moved)?;
        let mut store = open(&account, &keys)?;
        let previous = store.checkpoint()?;
        require(
            matches!(register(&account, &mut store, Directory::open(&root.path.join("copy"))?).await,
                Err(Error::Inaccessible { path, .. }) if path == town),
            "registered despite a missing root",
        )?;
        fs::create_dir(&town)?;
        require(
            matches!(Catalog::open(&account.path, &store).await, Err(Error::Changed(path)) if path == town),
            "empty replacement accepted",
        )?;
        fs::remove_dir(&town)?;
        symlink(&moved, &town)?;
        require(Catalog::open(&account.path, &store).await.is_err(), "followed replacement link")?;
        fs::remove_file(&town)?;
        fs::rename(&moved, &town)?;
        symlink(&account.path, town.join(EXCLUDED))?;
        require(
            matches!(Catalog::open(&account.path, &store).await,
                Err(Error::Inaccessible { path, .. }) if path == town.join(EXCLUDED)),
            "excluded link to private account accepted",
        )?;
        fs::remove_file(town.join(EXCLUDED))?;
        require(
            matches!(register(&account, &mut store, Directory::open(&account.path.join("store"))?).await,
                Err(Error::Overlap { .. })) && store.checkpoint()? == previous,
            "imported account storage or changed registration",
        )
    }).await
}

fn commit(root: &Cid, parent: Option<&Cid>) -> Result<EncodedObject> {
    let commit = Commit::new(
        ObjectRef::public(root.clone()),
        parent
            .cloned()
            .map(CommitParentRef::bare)
            .into_iter()
            .collect(),
        None,
        "synthetic local note",
        None,
        &CommitBounds::PUBLIC_V1,
    )?;
    Ok(encode_commit_object(
        &commit,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &ObjectBounds::PUBLIC_V1,
        &CommitBounds::PUBLIC_V1,
        FormatPolicy::DurableOnly,
    )?)
}

async fn append(
    account: &Account,
    store: &FsLocalStore,
    caller: &Directory,
    trace: &Trace,
    number: u64,
) -> Result {
    let view = Catalog::open(&account.path, store).await?;
    let history = view.history(caller)?;
    let (data, operation) = if number == 1 {
        (&trace.old, FIRST)
    } else {
        (&trace.new, SECOND)
    };
    let object = commit(data, history.saved_base().map(|e| &e.commit))?;
    let request = history.propose(operation, number, &object)?;
    let before = store.checkpoint()?;
    let changes = Catalog::prepare_save(&account.path, store, caller, &request).await?;
    for cid in [&trace.shared, data] {
        store.put_object(cid, trace.raw[cid].clone()).await?;
    }
    stage(store, &object, changes).await?;
    require(store.checkpoint()? == before, "split save")?;
    store.flush().await?;
    require(
        store.checkpoint()?.revision == before.revision + 1,
        "save did not cross one barrier",
    )
}

async fn stage(store: &FsLocalStore, object: &EncodedObject, changes: SaveMutations) -> Result {
    store
        .put_object(object.cid(), object.raw_bytes().into())
        .await?;
    store.pin_object(&changes.pin).await?;
    for put in changes.puts {
        store
            .put_metadata(&put.namespace, &put.key, put.value)
            .await?;
    }
    Ok(())
}

#[tokio::test]
async fn an_empty_mount_point_or_identical_copy_blocks_the_whole_catalog() -> Result {
    if !disk_supported().await? {
        return Ok(());
    }
    disposable(async |root| {
        let (account, keys) = setup(root)?;
        let mut store = open(&account, &keys)?;
        let town = root.path.join("town");
        let away = root.path.join("away");
        let other = root.path.join("other");
        fs::create_dir(&other)?;
        let key = register(&account, &mut store, Directory::open(&town)?).await?;
        let other_key = register(&account, &mut store, Directory::open(&other)?).await?;
        let other = Directory::open(&other)?;
        let trace = Trace::new()?;
        append(&account, &store, &Directory::open(&town)?, &trace, 1).await?;
        let first = commit(&trace.old, None)?;
        let second = commit(&trace.new, Some(first.cid()))?;
        let view = Catalog::open(&account.path, &store).await?;
        let edit = view
            .history(&Directory::open(&town)?)?
            .propose(SECOND, 2, &second)?;
        let unrelated = view.history(&other)?.propose(FIRST, 1, &first)?;
        drop(view);
        let before = store
            .verified_generation()
            .await?
            .ok_or(Failure::Check("missing inventory"))?;

        let blocked = async |store: &mut FsLocalStore| -> Result {
            let changed = |error| matches!(error, Error::Changed(path) if path == town);
            require(
                Catalog::open(&account.path, store)
                    .await
                    .is_err_and(changed),
                "opened a partial or rebound catalog",
            )?;
            for (caller, request) in [(&Directory::open(&town)?, &edit), (&other, &unrelated)] {
                require(
                    Catalog::prepare_save(&account.path, store, caller, request)
                        .await
                        .is_err_and(changed),
                    "prepared a save with an unresolved registration",
                )?;
            }
            for path in [&town, &away] {
                require(
                    register(&account, store, Directory::open(path)?)
                        .await
                        .is_err_and(changed),
                    "registered the replacement or displaced original",
                )?;
            }
            require(
                store
                    .verified_generation()
                    .await?
                    .is_some_and(|now| before.matches(&now)),
                "changed the account during a failed identity check",
            )
        };
        fs::rename(&town, &away)?;
        require(
            matches!(Catalog::prepare_save(&account.path, &store, &other, &unrelated).await,
                Err(Error::Inaccessible { path, .. }) if path == town),
            "prepared an unrelated save while a root was missing",
        )?;
        fs::create_dir(&town)?;
        blocked(&mut store).await?;
        fs::remove_dir(&town)?;
        fs::rename(root.path.join("copy"), &town)?;
        blocked(&mut store).await?;
        fs::rename(&town, root.path.join("copy"))?;
        fs::rename(&away, &town)?;

        drop(store);
        let store = open(&account, &keys)?;
        let restored = Catalog::open(&account.path, &store).await?;
        let caller = Directory::open(&town)?;
        let history = restored.history(&caller)?;
        let resumed = Catalog::prepare_save(&account.path, &store, &other, &unrelated).await?;
        require(
            restored.history(&other)?.key() == other_key
                && resumed.pin == *first.cid()
                && history.key() == key
                && restored.registry().require(&caller)?.exclusions() == [EXCLUDED]
                && history.edition(1)? == first.cid()
                && history.outcome(&edit)?.is_none()
                && store.pinned_cids().await? == [first.cid().clone()].into(),
            "original registrations or saved history did not resume",
        )
    })
    .await
}

#[tokio::test]
async fn interrupted_registration_nested_restart_and_older_label_damage() -> Result {
    if !disk_supported().await? {
        return Ok(());
    }
    disposable(async |root| {
        let (account, keys) = setup(root)?;
        let trace = Trace::new()?;
        let mut scanner = Scanner::new(&trace)?;
        let town = root.path.join("town");
        for bytes in [
            town.as_os_str().as_bytes(),
            EXCLUDED.as_bytes(),
            FOLDERS.as_str().as_bytes(),
            EDITIONS.as_str().as_bytes(),
            LOCAL_COMMITS_NAMESPACE.as_str().as_bytes(),
            &FIRST,
            &SECOND,
            b"synthetic local note",
        ] {
            scanner.add_all([Fingerprint::of(bytes)]);
        }
        let caller = Directory::open(&town)?;
        for task in [Task::Before, Task::After] {
            Worker::start(root, &keys, Job::Catalog(task))?.finish(Some(EXIT))?;
            scanner.scan(&account.capture()?)?;
            let store = open(&account, &keys)?;
            let catalog = Catalog::open(&account.path, &store).await?;
            require(
                catalog.registry().resolve(&caller)?.is_some() == (task == Task::After),
                "wrong recovered registration",
            )?;
        }
        let mut store = open(&account, &keys)?;
        let copy = root.path.join("copy");
        register(&account, &mut store, Directory::open(&copy)?).await?;
        append(&account, &store, &caller, &trace, 1).await?;
        append(&account, &store, &Directory::open(&copy)?, &trace, 1).await?;
        append(&account, &store, &caller, &trace, 3).await?;
        let view = Catalog::open(&account.path, &store).await?;
        let key = view.history(&caller)?.key();
        let older = store
            .list_metadata_keys(&EDITIONS)
            .await?
            .into_iter()
            .find(|name| name.starts_with(key.as_bytes()))
            .ok_or(Failure::Check("older label missing before damage"))?;
        scanner.add_all([Fingerprint::of(key.as_bytes()), Fingerprint::of(&older)]);
        require(
            store
                .put_object(&trace.cache, trace.raw[&trace.cache].clone())
                .await
                .is_err_and(|error| error.is_capacity_exceeded()),
            "evicted an edition to fit",
        )?;
        store
            .put_object(&trace.extra, trace.raw[&trace.extra].clone())
            .await?;
        store.flush().await?;
        drop(store);
        scanner.scan(&account.capture()?)?;
        let mut reader = Worker::start(root, &keys, Job::Catalog(Task::Nested))?;
        let mut observed = vec![0; key.as_bytes().len()];
        std::io::Read::read_exact(&mut reader.pipe, &mut observed)?;
        require(observed == key.as_bytes(), "folder key changed at restart")?;
        success(reader)?;
        require(
            fs::read_dir(&town)?.count() == 2,
            "unexpected working-folder sidecar",
        )?;
        let image = account.capture()?;
        scanner.scan(&image)?;
        let label = Row::Named(RecordKey::Metadata(EDITIONS, older.as_ref().into()));
        for damage in [Damage::Omit, Damage::Flip] {
            disposable(async |fixture| {
                fixture.dir.create_dir("account")?;
                let damaged = private_account(fixture)?;
                image.restore(&damaged)?;
                keys.damage(&damaged.dir, &label, damage)?;
                success(Worker::start(fixture, &keys, Job::Catalog(Task::Damaged))?)
            })
            .await?;
        }
        Ok(())
    })
    .await
}
