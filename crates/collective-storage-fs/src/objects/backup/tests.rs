use std::cell::Cell;
use std::fs::{self, File, Permissions};
use std::io::{self, Write};
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::fs::{PermissionsExt, symlink};
use std::os::unix::net::UnixStream;
use std::process::{Command, Stdio};
use std::rc::Rc;

use async_io::block_on;
use collective_runtime::CancellationToken;
use collective_storage::{MetadataNamespace, StoreKeyProvider};

use super::*;
use crate::keychain::tests::{observed_provider, provider};
use crate::objects::cuts::{Event, Point, observe};
use crate::objects::lock;
use crate::objects::tests::{LIMITS, object, with_account};

const KEY: [u8; 32] = [0x56; 32];
const NOTE: &[u8] = b"offline confidential pending edition";
const PATH: &[u8] = b"/disposable/working-folder/secret";
const NS: MetadataNamespace = MetadataNamespace::from_static("synthetic.private-pins");

fn pipe(bytes: &[u8]) -> BackupPipe {
    let (reader, mut writer) = io::pipe().unwrap();
    writer.write_all(bytes).unwrap();
    BackupPipe::duplicate_inherited(reader.as_raw_fd()).unwrap()
}

fn location(parent: &PrivateDirectory) -> ArchiveLocation {
    ArchiveLocation::at(parent.clone(), "archive").unwrap()
}

fn archive(parent: &PrivateDirectory) -> Result<VerifiedBackup> {
    VerifiedBackup::open(
        location(parent),
        pipe(&KEY),
        &CancellationToken::new(),
        |_, _, _| Ok(()),
    )
}

#[test]
fn inherited_key_is_one_nonzero_binary_value_and_eof_from_a_read_pipe_only() {
    let cancel = CancellationToken::new();
    for bytes in [&[][..], &[0; 32], &[1; 31], &[1; 33]] {
        assert_eq!(
            pipe(bytes).read_key(&cancel).err(),
            Some(ProtectionError::InvalidBackupKey.into())
        );
    }
    assert!(pipe(&KEY).read_key(&cancel).is_ok());
    let (reader, writer) = io::pipe().unwrap();
    let (socket, _peer) = UnixStream::pair().unwrap();
    let file = File::open("Cargo.toml").unwrap();
    for fd in [
        -1,
        0,
        1,
        2,
        file.as_raw_fd(),
        writer.as_raw_fd(),
        socket.as_raw_fd(),
    ] {
        assert!(BackupPipe::duplicate_inherited(fd).is_err());
    }
    let locked = BackupPipe::duplicate_inherited(reader.as_raw_fd()).unwrap();
    assert_eq!(
        locked
            .read_checked(&cancel, || Err(ProtectionError::Locked.into()))
            .err(),
        Some(ProtectionError::Locked.into())
    );
    let waiting = BackupPipe::duplicate_inherited(reader.as_raw_fd()).unwrap();
    cancel.cancel();
    assert_eq!(
        waiting.read_key(&cancel).err(),
        Some(ProtectionError::Cancelled.into())
    );
}

#[test]
fn inherited_key_pipe_works_with_piped_or_socket_stdio_and_rejects_dup_of_piped_stdin() {
    let run_child = |stdout: Stdio| {
        let (reader, mut writer) = io::pipe().unwrap();
        writer.write_all(&KEY).unwrap();
        drop(writer);
        rustix::io::fcntl_setfd(&reader, rustix::io::FdFlags::empty()).unwrap();
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "objects::backup::tests::piped_stdio_child",
                "--ignored",
            ])
            .env("COLLECTIVE_TEST_KEY_FD", reader.as_raw_fd().to_string())
            .stdin(Stdio::piped())
            .stdout(stdout)
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let _stdin = child.stdin.take().unwrap();
        drop(reader);
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "child failed ({}):\nstdout: {}\nstderr: {}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    };

    run_child(Stdio::piped());

    let (socket, _peer) = UnixStream::pair().unwrap();
    run_child(Stdio::from(OwnedFd::from(socket)));
}

#[test]
#[ignore = "started by the parent with piped/socket stdio and an inherited key pipe"]
fn piped_stdio_child() {
    use rustix::fs::{FileType, OFlags, fcntl_getfl, fcntl_setfl, fstat};

    let fd: i32 = std::env::var("COLLECTIVE_TEST_KEY_FD")
        .unwrap()
        .parse()
        .unwrap();
    assert_eq!(
        FileType::from_raw_mode(fstat(io::stdin()).unwrap().st_mode),
        FileType::Fifo
    );
    assert!(matches!(
        FileType::from_raw_mode(fstat(io::stdout()).unwrap().st_mode),
        FileType::Fifo | FileType::Socket
    ));
    assert_eq!(
        FileType::from_raw_mode(fstat(io::stderr()).unwrap().st_mode),
        FileType::Fifo
    );

    let cancel = CancellationToken::new();
    let key = BackupPipe::duplicate_inherited(fd)
        .unwrap()
        .read_key(&cancel)
        .unwrap();
    assert_eq!(key.key.as_ref(), &KEY);

    let (nb_reader, mut nb_writer) = io::pipe().unwrap();
    let nb_flags = fcntl_getfl(&nb_reader).unwrap();
    fcntl_setfl(&nb_reader, nb_flags | OFlags::NONBLOCK).unwrap();
    let nb_pipe = BackupPipe::duplicate_inherited(nb_reader.as_raw_fd()).unwrap();
    assert_eq!(
        nb_pipe
            .read_checked(&cancel, || Err(ProtectionError::Locked.into()))
            .err(),
        Some(ProtectionError::Locked.into())
    );
    nb_writer.write_all(&KEY).unwrap();
    drop(nb_writer);
    let nb_key = BackupPipe::duplicate_inherited(nb_reader.as_raw_fd())
        .unwrap()
        .read_key(&cancel)
        .unwrap();
    assert_eq!(nb_key.key.as_ref(), &KEY);

    let dup_stdin = rustix::io::dup(io::stdin()).unwrap();
    assert!(dup_stdin.as_raw_fd() > 2);
    let orig_stdin = fcntl_getfl(io::stdin()).unwrap();
    assert!(!orig_stdin.contains(OFlags::NONBLOCK));
    assert!(BackupPipe::duplicate_inherited(dup_stdin.as_raw_fd()).is_err());
    assert_eq!(fcntl_getfl(io::stdin()).unwrap(), orig_stdin);

    fcntl_setfl(io::stdin(), orig_stdin | OFlags::NONBLOCK).unwrap();
    assert!(BackupPipe::duplicate_inherited(dup_stdin.as_raw_fd()).is_err());
    assert_eq!(
        fcntl_getfl(io::stdin()).unwrap(),
        orig_stdin | OFlags::NONBLOCK
    );
    fcntl_setfl(io::stdin(), orig_stdin).unwrap();
}

fn populated(dir: &PrivateDirectory, keys: &impl Custody) -> FsLocalStore {
    let mut source = ObjectStore::create_confirmed(dir, keys, LIMITS).unwrap();
    let (cid, bytes) = object(NOTE);
    source.put_object(&cid, bytes).unwrap();
    source.pin_object(&cid).unwrap();
    source.put_metadata(&NS, PATH, NOTE.into()).unwrap();
    source.flush().unwrap();
    FsLocalStore::new(source)
}

#[test]
fn empty_snapshot_reopens_with_only_the_new_provider_but_cannot_prove_its_own_freshness() {
    with_account(|parent, _| {
        let source_dir = parent.create_dir("src").unwrap();
        let old = provider();
        let source =
            FsLocalStore::new(ObjectStore::create_confirmed(&source_dir, &old, LIMITS).unwrap());
        let snapshot = source.backup(location(parent), pipe(&KEY)).unwrap();
        drop(source);
        let target = parent.create_dir("dst").unwrap();
        let fresh = provider();
        let backup = archive(parent).unwrap();
        let limits = backup.limits();
        drop(restore(&target, lock(&target).unwrap(), &fresh, backup, limits).unwrap());
        assert_eq!(
            ObjectStore::open(&target, &old).err(),
            Some(ProtectionError::MissingKey.into())
        );
        let restored = FsLocalStore::new(ObjectStore::open(&target, &fresh).unwrap());
        assert!(restored.pending_restore().unwrap() == Some(snapshot));
        assert!(restored.verify_restore_source(&restored).is_err());
        assert_eq!(
            block_on(restored.storage_usage()).unwrap().durable_bytes(),
            0
        );
    });
}

#[test]
fn restored_snapshot_is_independent_and_only_an_exact_rechecked_source_can_unfence_it() {
    with_account(|parent, path| {
        let root = path.parent().unwrap();
        let working = root.join("working");
        fs::write(&working, NOTE).unwrap();
        let original = parent.create_dir("original").unwrap();
        let target = parent.create_dir("target").unwrap();
        let keys = provider();
        let mut source = populated(&original, &keys);
        let snapshot = source.backup(location(parent), pipe(&KEY)).unwrap();
        let backup = archive(parent).unwrap();
        assert!(snapshot == backup.snapshot() && backup.limits() == LIMITS);
        let limits = Limits::new(1 << 20, 16 << 20);
        let restored = restore(&target, lock(&target).unwrap(), &keys, backup, limits).unwrap();
        assert_ne!(
            restored.checkpoint().unwrap().identity.store,
            snapshot.checkpoint.identity.store
        );
        assert_ne!(
            fs::read(root.join("original/store/data")).unwrap(),
            fs::read(root.join("target/store/data")).unwrap()
        );
        assert!(keys.provision(None).is_err());
        assert_eq!(lock(&target).err(), Some(LocalStoreError::Busy));
        drop(restored);
        let open = || FsLocalStore::new(ObjectStore::open(&target, &keys).unwrap());
        let mut restored = open();
        let (cid, bytes) = object(NOTE);
        let blocked = Err(ProtectionError::ReconciliationRequired.into());
        assert!(restored.pending_restore().unwrap() == Some(snapshot));
        block_on(async {
            assert_eq!(
                restored.storage_usage().await.unwrap().budget_bytes,
                1 << 20
            );
            assert_eq!(restored.put_object(&cid, bytes.clone()).await, blocked);
            assert_eq!(restored.delete_object(&cid).await, blocked);
            assert_eq!(restored.pin_object(&cid).await, blocked);
            assert_eq!(restored.unpin_object(&cid).await, blocked);
            assert_eq!(
                restored
                    .put_metadata(&NS, PATH, b"change".as_slice().into())
                    .await,
                blocked
            );
            assert_eq!(restored.delete_metadata(&NS, PATH).await, blocked);
            assert_eq!(restored.flush().await, blocked);
            assert_eq!(restored.collect_garbage().map(drop), blocked);
            assert_eq!(restored.get_object(&cid).await.unwrap(), bytes);
            assert!(restored.is_pinned(&cid).await.unwrap());
            assert_eq!(
                &*restored.get_metadata(&NS, PATH).await.unwrap().unwrap(),
                NOTE
            );
        });
        assert_eq!(
            restored.reconcile(&mut source, |_| blocked.clone()),
            blocked
        );
        drop(restored);
        let mut restored = open();
        restored.reconcile(&mut source, |_| Ok(())).unwrap();
        drop(restored);
        let restored = open();
        assert!(restored.pending_restore().unwrap().is_none());
        block_on(async {
            restored.delete_metadata(&NS, PATH).await.unwrap();
            restored.flush().await.unwrap();
            assert_eq!(
                &*source.get_metadata(&NS, PATH).await.unwrap().unwrap(),
                NOTE
            );
        });
        assert_eq!(fs::read(&working).unwrap(), NOTE);
    });
}

#[test]
fn a_newer_checkpoint_or_a_nonempty_target_cannot_be_acknowledged_away() {
    with_account(|parent, _| {
        let keys = provider();
        let original = parent.create_dir("src").unwrap();
        let mut source = populated(&original, &keys);
        source.backup(location(parent), pipe(&KEY)).unwrap();
        let target = parent.create_dir("dst").unwrap();
        let mut restored = restore(
            &target,
            lock(&target).unwrap(),
            &keys,
            archive(parent).unwrap(),
            LIMITS,
        )
        .unwrap();
        block_on(async {
            source.delete_metadata(&NS, PATH).await.unwrap();
            source.flush().await.unwrap();
        });
        assert_eq!(
            restored.reconcile(&mut source, |_| panic!("must check the source first")),
            Err(ProtectionError::ReconciliationRequired.into())
        );
        drop(restored);
        assert!(
            restore(
                &target,
                lock(&target).unwrap(),
                &keys,
                archive(parent).unwrap(),
                LIMITS
            )
            .is_err()
        );
        let restored = FsLocalStore::new(ObjectStore::open(&target, &keys).unwrap());
        assert!(restored.pending_restore().unwrap().is_some());
    });
}

#[test]
fn wrong_key_reordering_damage_truncation_trailing_data_and_replacement_fail_closed() {
    with_account(|parent, path| {
        let file = path.with_file_name("archive");
        let keys = provider();
        let source = populated(&parent.create_dir("src").unwrap(), &keys);
        source.backup(location(parent), pipe(&KEY)).unwrap();
        let bytes = fs::read(&file).unwrap();
        assert!(source.backup(location(parent), pipe(&KEY)).is_err());
        assert_eq!(fs::read(&file).unwrap(), bytes);
        assert!(
            VerifiedBackup::open(
                location(parent),
                pipe(&[7; 32]),
                &CancellationToken::new(),
                |_, _, _| Ok(())
            )
            .is_err()
        );
        let end = |start: usize| {
            start + 4 + u32::from_be_bytes(bytes[start..start + 4].try_into().unwrap()) as usize
        };
        let first = end(alkali::symmetric::cipher_stream::HEADER_LENGTH);
        let second = end(first);
        let third = end(second);
        let swapped = [
            &bytes[..first],
            &bytes[second..third],
            &bytes[first..second],
            &bytes[third..],
        ]
        .concat();
        let mut corrupt = bytes.clone();
        corrupt[first + 5] ^= 1;
        for bad in [
            swapped,
            corrupt,
            bytes[..end(third)].to_vec(),
            bytes[..bytes.len() - 1].to_vec(),
            [&bytes[..], &[0]].concat(),
        ] {
            fs::write(&file, bad).unwrap();
            assert!(archive(parent).is_err());
        }
        fs::write(&file, &bytes).unwrap();
        let checked = archive(parent).unwrap();
        fs::rename(&file, path.with_file_name("other")).unwrap();
        parent
            .create_file("archive")
            .unwrap()
            .write_all(&bytes)
            .unwrap();
        let target = parent.create_dir("dst").unwrap();
        assert!(restore(&target, lock(&target).unwrap(), &keys, checked, LIMITS).is_err());
        assert!(!path.with_file_name("dst").join("store/head").exists());
    });
}

#[test]
fn authentic_messages_still_require_correct_cids_unique_records_and_an_exact_inventory() {
    use alkali::symmetric::cipher_stream::{EncryptionStream, OVERHEAD_LENGTH};
    use collective_storage::RecordKey;
    use sha2_11::{Digest, Sha256};

    with_account(|parent, _| {
        let (cid, raw) = object(NOTE);
        let right = crate::record::frame(&RecordKey::Object(cid), &raw);
        let wrong = crate::record::frame(&RecordKey::Object(object(b"other").0), &raw);
        for (name, frame, copies, bad_total, bad_digest) in [
            ("valid", &right, 1, false, false),
            ("wrong", &wrong, 1, false, false),
            ("duplicate", &right, 2, false, false),
            ("size", &right, 1, true, false),
            ("inventory", &right, 1, false, true),
        ] {
            let cancel = CancellationToken::new();
            let key = pipe(&KEY).read_key(&cancel).unwrap();
            let mut stream = EncryptionStream::new(&key.key).unwrap();
            drop(key);
            let mut file = parent.create_file(name).unwrap();
            file.write_all(&stream.get_header()).unwrap();
            let mut put = |cipher: &[u8]| {
                file.write_all(&(cipher.len() as u32).to_be_bytes())
                    .unwrap();
                file.write_all(cipher).unwrap();
            };
            let mut header = crate::keys::VERSION.to_be_bytes().to_vec();
            header.extend([3; 32]);
            let total = raw.len() as u64 * copies + u64::from(bad_total);
            for n in [1, 1 << 20, 8 << 20, total, 0, copies] {
                header.extend(n.to_be_bytes());
            }
            let mut hash = Sha256::new();
            for plain in std::iter::once(header.as_slice())
                .chain(std::iter::repeat_n(frame.as_slice(), copies as usize))
            {
                let mut cipher = vec![0; plain.len() + OVERHEAD_LENGTH];
                stream
                    .encrypt(plain, Some(stream::DOMAIN), &mut cipher)
                    .unwrap();
                put(&cipher);
            }
            for _ in 0..copies {
                hash.update((frame.len() as u64).to_be_bytes());
                hash.update(frame.as_slice());
            }
            let mut digest = hash.finalize();
            digest[0] ^= u8::from(bad_digest);
            let mut cipher = vec![0; digest.len() + OVERHEAD_LENGTH];
            stream
                .finalise(&digest, Some(stream::DOMAIN), &mut cipher)
                .unwrap();
            put(&cipher);
            let path = ArchiveLocation::at(parent.clone(), name).unwrap();
            let result = VerifiedBackup::open(path, pipe(&KEY), &cancel, |_, _, _| Ok(()));
            assert_eq!(result.is_ok(), name == "valid", "{name}");
        }
    });
}

#[test]
fn archive_permissions_links_and_budgets_are_checked_before_publication() {
    with_account(|parent, path| {
        let file = path.with_file_name("archive");
        let keys = provider();
        let src = parent.create_dir("src").unwrap();
        let source = populated(&src, &keys);
        let reopen = || FsLocalStore::new(ObjectStore::open(&src, &keys).unwrap());
        let unsafe_dir = path.with_file_name("exposed");
        let held = location(&parent.create_dir("exposed").unwrap());
        fs::set_permissions(&unsafe_dir, Permissions::from_mode(0o755)).unwrap();
        assert!(source.backup(held, pipe(&KEY)).is_err());
        assert!(!unsafe_dir.join("archive").exists());
        let link = path.with_file_name("alias");
        symlink(&file, &link).unwrap();
        let alias = ArchiveLocation::at(parent.clone(), "alias").unwrap();
        assert!(reopen().backup(alias, pipe(&KEY)).is_err());
        reopen().backup(location(parent), pipe(&KEY)).unwrap();
        let target = parent.create_dir("dst").unwrap();
        for limits in [Limits::new(1, 1 << 24), Limits::new(1024, 1024)] {
            assert!(
                restore(
                    &target,
                    lock(&target).unwrap(),
                    &keys,
                    archive(parent).unwrap(),
                    limits
                )
                .is_err_and(|e| e.is_capacity_exceeded())
            );
            assert!(target.is_empty().unwrap());
        }
        let other = path.with_file_name("other");
        fs::hard_link(&file, &other).unwrap();
        assert!(archive(parent).is_err());
        fs::remove_file(other).unwrap();
        fs::set_permissions(&file, Permissions::from_mode(0o640)).unwrap();
        assert!(archive(parent).is_err());
    });
}

#[test]
fn cold_files_before_checkpoint_and_before_switch_are_blind_and_never_select_partial_data() {
    with_account(|parent, path| {
        let file = path.with_file_name("archive");
        let (keys, exposes_key) = observed_provider();
        let source = populated(&parent.create_dir("src").unwrap(), &keys);
        let (cid, raw) = object(NOTE);
        let marks = [
            NOTE,
            PATH,
            NS.as_str().as_bytes(),
            &KEY,
            &raw[..16],
            cid.digest(),
            cid.as_canonical_bytes(),
            cid.to_text().as_bytes(),
        ]
        .map(<[u8]>::to_vec);
        let found = Rc::new(move |bytes: &[u8]| {
            exposes_key(bytes) || marks.iter().any(|m| bytes.windows(m.len()).any(|w| w == m))
        });
        assert!(found(&raw) && found(PATH) && found(&KEY));
        let partial = Rc::new(Cell::new(0));
        let guard = {
            let found = found.clone();
            let file = file.clone();
            let partial = partial.clone();
            observe(move |event| {
                if matches!(event, Event::Barrier(Point::AfterRows)) {
                    let image = fs::read(&file).unwrap();
                    assert!(!found(&image));
                    partial.set(image.len());
                }
                None
            })
        };
        source.backup(location(parent), pipe(&KEY)).unwrap();
        drop(guard);
        assert!((1..fs::metadata(&file).unwrap().len()).contains(&(partial.get() as u64)));
        assert!(!found(&fs::read(&file).unwrap()));
        let target = parent.create_dir("dst").unwrap();
        let target_path = path.with_file_name("dst").join("store");
        let owner = lock(&target).unwrap();
        let cancel = owner.cancel.clone();
        let scanned = Rc::new(Cell::new(false));
        let wal = scanned.clone();
        let guard = observe(move |event| {
            if let Event::Barrier(point @ (Point::BeforeWalSync | Point::BeforeRename)) = event {
                assert!(!target_path.join("head").exists());
                for entry in fs::read_dir(&target_path).unwrap() {
                    let entry = entry.unwrap();
                    assert!(!found(entry.file_name().as_encoded_bytes()));
                    assert!(!found(&fs::read(entry.path()).unwrap()));
                }
                if point == Point::BeforeRename {
                    cancel.cancel();
                } else {
                    wal.set(true);
                }
            }
            None
        });
        assert_eq!(
            restore(&target, owner, &keys, archive(parent).unwrap(), LIMITS).err(),
            Some(ProtectionError::Cancelled.into())
        );
        drop(guard);
        assert!(scanned.get());
        assert!(!path.with_file_name("dst").join("store/head").exists());
        assert_eq!(
            ObjectStore::open(&target, &keys).err(),
            Some(ProtectionError::IncompleteCreation.into())
        );
        assert_eq!(&*block_on(source.get_object(&cid)).unwrap(), &*raw);
    });
}

#[test]
fn unreconciled_restored_store_can_be_retired_without_affecting_the_original() {
    with_account(|parent, path| {
        let root = path.parent().unwrap();
        let keys = provider();
        let original = parent.create_dir("original").unwrap();
        let target = parent.create_dir("target").unwrap();
        let source = populated(&original, &keys);
        let original_id = source.checkpoint().unwrap().identity;
        let snapshot = source.backup(location(parent), pipe(&KEY)).unwrap();
        drop(source);

        let restored = restore(
            &target,
            lock(&target).unwrap(),
            &keys,
            archive(parent).unwrap(),
            LIMITS,
        )
        .unwrap();
        let restored_id = restored.checkpoint().unwrap().identity;
        assert_ne!(restored_id, original_id);
        drop(restored);

        let restored = FsLocalStore::new(ObjectStore::open(&target, &keys).unwrap());
        let blocked = Err(ProtectionError::ReconciliationRequired.into());
        assert!(restored.pending_restore().unwrap() == Some(snapshot));
        assert_eq!(block_on(restored.flush()), blocked);
        assert_eq!(restored.rotate(&keys).map(drop), blocked);

        restored.retire(&keys).unwrap();
        assert!(!root.join("target/store").exists());
        assert!(target.is_empty().unwrap());
        assert_eq!(
            keys.unlock(restored_id).err(),
            Some(ProtectionError::MissingKey.into())
        );

        let reopened = FsLocalStore::new(ObjectStore::open(&original, &keys).unwrap());
        assert_eq!(reopened.checkpoint().unwrap().identity, original_id);
        let (cid, bytes) = object(NOTE);
        block_on(async {
            assert_eq!(reopened.get_object(&cid).await.unwrap(), bytes);
            assert_eq!(
                &*reopened.get_metadata(&NS, PATH).await.unwrap().unwrap(),
                NOTE
            );
        });
    });
}
