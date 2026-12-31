use std::fs::{self, File, Permissions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::PermissionsExt;

use collective_storage_fs::{PrivateDirectory, SodiumProtection};

use super::*;
use crate::runner::{measure, prepare, prime};
use crate::schedule::Phase;
use crate::telemetry::LIMITS;
use crate::telemetry::disk::{Syncs, prime_device_counters};
use crate::workload::Workload;

fn fixture(test: impl FnOnce(&Path)) {
    let tmp = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let path = tmp.path().canonicalize().unwrap();
    let trusted = File::open(&path).unwrap();
    let opened = PrivateDirectory::anchor(&path, &trusted);
    #[cfg(target_os = "linux")]
    if matches!(
        nix::sys::statfs::fstatfs(&trusted)
            .unwrap()
            .filesystem_type(),
        nix::sys::statfs::OVERLAYFS_SUPER_MAGIC | nix::sys::statfs::TMPFS_MAGIC
    ) {
        assert!(opened.is_err_and(|e| e.kind() == ErrorKind::Unsupported));
        assert!(matches!(
            Disk::create(&path, Candidate::Files, Protection::Diagnostic),
            Err(Failure::Protection)
        ));
        return;
    }
    opened.unwrap();
    test(&path);
}

fn protected() -> Protection {
    prime_device_counters();
    Protection::Protected(SodiumProtection::provision(None, |_, _| Ok(()), || Ok(())).unwrap())
}

#[test]
fn all_layouts_replay_verified_phases_in_both_arms() {
    let input = Workload::tiny();
    for candidate in Candidate::ALL {
        for secure in [true, false] {
            for phase in Phase::ALL {
                fixture(|path| {
                    let protection = if secure {
                        protected()
                    } else {
                        Protection::Diagnostic
                    };
                    let mut disk = Disk::create(path, candidate, protection).unwrap();
                    prepare(&input, &mut disk, phase).unwrap();
                    let before = disk.revision;
                    prime(&input, &mut disk, phase).unwrap();
                    assert_eq!(disk.revision, before);
                    let obs = measure(&input, &mut disk, phase);
                    assert_eq!(
                        obs.failures,
                        [],
                        "{candidate:?}, protected={secure}, {phase:?}"
                    );
                    let m = obs.measurement.unwrap();
                    assert!(m.elapsed_ns > 0 && m.cpu_ns > 0 && m.peak_rss_bytes > 0);
                    assert!(m.engine.peak_disk_blocks.allocated_bytes().unwrap() > 0);
                    assert!((1..=LIMITS.cache_bytes).contains(&m.engine.peak_cache_bytes));
                    assert!(m.engine.peak_logical_bytes > 0);
                    assert!(m.engine.sync_count > 0 && m.engine.sync_ns > 0);
                    let auxiliary = m.engine.peak_auxiliary_bytes.unwrap();
                    if phase == Phase::Import && candidate != Candidate::Redb {
                        assert!(auxiliary.wal > 0);
                        assert_eq!(auxiliary.staging > 0, candidate == Candidate::Files);
                    }
                    assert_eq!(
                        m.engine.device_write_bytes.is_some(),
                        cfg!(any(target_os = "linux", target_os = "macos"))
                    );
                    assert_eq!(
                        m.engine.device_read_bytes.is_some(),
                        cfg!(any(target_os = "linux", target_os = "macos"))
                    );
                    match phase {
                        Phase::Read => {
                            assert_eq!(m.timings.operations_ns.len(), input.paths.len());
                            assert!(m.timings.first_open_ns.is_some());
                        }
                        Phase::Edit => {
                            assert_eq!(m.timings.operations_ns.len(), input.saves.len() - 1)
                        }
                        Phase::Import | Phase::ReleaseGc => assert!(m.timings.restart_ns.is_some()),
                    }
                    if phase == Phase::ReleaseGc {
                        assert_eq!(disk.durable.pins.len(), 2);
                        assert_eq!(disk.durable.tip, Some(input.save(input.last()).commit));
                    }
                });
            }
        }
    }
}

#[test]
fn open_requires_exclusive_private_ownership_and_discards_unpublished_work() {
    let tmp = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o755))
        .tempdir()
        .unwrap();
    let root = tmp.path().canonicalize().unwrap();
    fs::set_permissions(&root, Permissions::from_mode(0o755)).unwrap();
    assert!(
        PrivateDirectory::anchor(&root, &File::open(&root).unwrap())
            .is_err_and(|e| e.kind() == ErrorKind::PermissionDenied)
    );
    assert!(matches!(
        Disk::create(&root, Candidate::Sqlite, Protection::Diagnostic),
        Err(Failure::Protection)
    ));
    assert_eq!(root.read_dir().unwrap().count(), 0);
    for candidate in Candidate::ALL {
        fixture(|path| {
            let mut engine = Disk::create(path, candidate, protected()).unwrap();
            assert!(Directory::open(path, false).is_err());
            engine
                .put(digest(b"staged"), Buffer::from(b"staged".as_slice()))
                .unwrap();
            engine.reopen().unwrap();
            assert!(engine.get(&digest(b"staged")).unwrap().is_none());
            assert!(Directory::open(path, false).is_err());
            let inherited = engine.session().unwrap().dir.duplicate_lock();
            drop(engine);
            assert!(Directory::open(path, false).is_ok());
            drop(inherited);
        });
    }
}

#[test]
fn effective_sqlite_settings_are_not_just_requested() {
    for candidate in [Candidate::Sqlite, Candidate::Files] {
        fixture(|path| {
            let mut engine = Disk::create(path, candidate, Protection::Diagnostic).unwrap();
            engine.reopen().unwrap();
            let Backend::Sqlite(conn) = &engine.session().unwrap().db else {
                unreachable!()
            };
            database::verify_sqlite(conn).unwrap();
            conn.execute_batch("PRAGMA synchronous=NORMAL").unwrap();
            assert_eq!(engine.flush(), Err(Failure::Durability));
        });
    }
}

#[test]
fn redb_rejects_an_observed_single_phase_commit() {
    fixture(|path| {
        let engine = Disk::create(path, Candidate::Redb, Protection::Diagnostic).unwrap();
        let Backend::Redb(db) = &engine.session().unwrap().db else {
            unreachable!()
        };
        let mut misconfigured = db.begin_write().unwrap();
        misconfigured.set_two_phase_commit(false);
        assert_eq!(
            database::commit_redb(misconfigured, &engine.meter.syncs),
            Err(Failure::Durability)
        );
    });
}

#[test]
fn redb_recovers_cleanly_if_recovery_required_clears_before_repair_finishes() {
    let input = Workload::tiny();
    let key = input.leaf(1, 0);
    let expected = input.nodes[&key].bytes.clone();
    fixture(|live| {
        let mut engine = Disk::create(live, Candidate::Redb, Protection::Diagnostic).unwrap();
        engine.put(key, expected.clone()).unwrap();
        engine.flush().unwrap();
        // Capture the live database before clean drop, then clear redb's
        // RECOVERY_REQUIRED header bit (0x02 at byte 9) to simulate a crash
        // during end_repair() before allocator state is durably committed.
        let mut bytes = fs::read(live.join("data")).unwrap();
        assert_ne!(bytes[9] & 0x02, 0);
        bytes[9] &= !0x02;
        fixture(|copy| {
            let dir = PrivateDirectory::anchor(copy, &File::open(copy).unwrap()).unwrap();
            dir.create_file("lock").unwrap();
            dir.create_file("data").unwrap().write_all(&bytes).unwrap();
            let mut recovered = Disk::cold(copy, Candidate::Redb, Protection::Diagnostic, 1);
            recovered.begin_phase().unwrap();
            let Backend::Redb(db) = &mut recovered.session.as_mut().unwrap().db else {
                unreachable!()
            };
            assert!(db.check_integrity().unwrap());
            assert_eq!(recovered.get(&key).unwrap().as_ref(), Some(&expected));
            drop(recovered);
            let mut again = Disk::cold(copy, Candidate::Redb, Protection::Diagnostic, 1);
            again.begin_phase().unwrap();
            assert_eq!(again.get(&key).unwrap().as_ref(), Some(&expected));
            assert_eq!(again.keys().unwrap(), vec![key]);
        });
    });
}

#[test]
fn a_corrupted_database_header_fails_with_vetoing_corrupt_local_data() {
    for candidate in Candidate::ALL {
        fixture(|path| {
            let mut engine = Disk::create(path, candidate, protected()).unwrap();
            engine.finish_phase().unwrap();
            let db_path = path.join("data");
            let mut bytes = fs::read(&db_path).unwrap();
            bytes[0] ^= 1;
            fs::write(&db_path, bytes).unwrap();
            let error = engine.begin_phase().unwrap_err();
            assert_eq!(error, Failure::CorruptLocalData, "{candidate:?}");
            assert!(error.vetoes());
        });
    }
}

#[test]
fn a_damaged_root_checkpoint_prevents_even_an_empty_reopen() {
    for candidate in Candidate::ALL {
        fixture(|path| {
            let mut engine = Disk::create(path, candidate, protected()).unwrap();
            engine
                .session
                .as_mut()
                .unwrap()
                .db
                .write(&engine.meter.syncs, &probe::Probe::default(), |tx| {
                    tx.put(&[], b"not a checkpoint", true)
                })
                .unwrap();
            assert_eq!(engine.reopen(), Err(Failure::Protection));
        });
    }
}

#[test]
fn blinded_files_are_independent_and_a_changed_page_is_not_a_miss() {
    let input = Workload::tiny();
    let key = input.leaf(1, 0);
    let mut names = BTreeSet::new();
    for _ in 0..2 {
        fixture(|path| {
            let mut disk = Disk::create(path, Candidate::Files, protected()).unwrap();
            prepare(&input, &mut disk, Phase::Read).unwrap();
            let name = filename(disk.protection.lookup(&key).unwrap());
            assert_eq!(name.len(), 64);
            assert!(names.insert(name.clone()));
            let file = path.join(&name);
            assert_ne!(
                fs::read(&file).unwrap().as_slice(),
                &*input.nodes[&key].bytes
            );
            File::options()
                .write(true)
                .open(file)
                .unwrap()
                .write_all(b"damage")
                .unwrap();
            assert_eq!(disk.get(&key), Err(Failure::Protection));
        });
    }
}

#[test]
fn directory_stage_and_sync_each_record_one_sync_barrier() {
    fixture(|path| {
        let mut dir = Directory::open(path, true).unwrap();
        let syncs = Syncs::default();
        dir.stage(LookupToken(digest(b"row")), b"payload", &syncs)
            .unwrap();
        assert_eq!(syncs.checked_count().unwrap(), 1);
        dir.sync(&syncs).unwrap();
        assert_eq!(syncs.checked_count().unwrap(), 2);
    });
}

#[test]
fn directory_drop_unlocks_even_while_a_cloned_descriptor_survives() {
    fixture(|path| {
        let dir = Directory::open(path, true).unwrap();
        let inherited = dir.duplicate_lock();
        assert_eq!(Directory::open(path, false).err(), Some(Failure::Busy));
        drop(dir);
        let reopened = Directory::open(path, false);
        assert!(reopened.is_ok());
        drop(reopened);
        drop(inherited);
    });
}
