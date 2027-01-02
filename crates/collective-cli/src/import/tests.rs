use std::fs;
use std::os::unix::fs::{FileExt, PermissionsExt, symlink};
use std::os::unix::net::UnixListener;

use collective_fs::draft::file::MAX_DATA_BYTES;

use super::*;
use crate::control::PrivateDir;

#[test]
fn imports_the_same_frozen_public_batch_in_either_creation_order() {
    let mut binary = vec![0xff; MAX_DATA_BYTES];
    binary.extend_from_slice(&[0, 1, 0x80]);
    let mut files = [
        ("town/map.bin", binary.as_slice()),
        (".notes/page", b"1890\r\n"),
        ("town/.empty", b""),
    ];
    let expected = build_snapshot(
        &[
            SnapshotEntry::Directory { path: "town/empty" },
            SnapshotEntry::File {
                path: ".notes/page",
                bytes: b"1890\r\n",
            },
            SnapshotEntry::File {
                path: "town/.empty",
                bytes: b"",
            },
            SnapshotEntry::File {
                path: "town/map.bin",
                bytes: &binary,
            },
        ],
        LIMITS,
        FormatPolicy::AllowDraft,
    )
    .unwrap();
    for mode in [0o400, 0o700] {
        let dir = PrivateDir::new();
        for (name, bytes) in files {
            let path = dir.0.join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, bytes).unwrap();
            fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
        }
        fs::create_dir(dir.0.join("town/empty")).unwrap();
        let imported = import_directory(&dir.0).unwrap();
        assert_eq!(fs::read(dir.0.join("town/map.bin")).unwrap(), binary);
        fs::remove_file(dir.0.join("town/map.bin")).unwrap();
        fs::write(dir.0.join("new"), b"later").unwrap();
        assert_eq!(imported, expected);
        files.reverse();
    }
}

#[test]
fn empty_root_has_no_entry_for_the_source_directory_itself() {
    let dir = PrivateDir::new();
    assert_eq!(
        import_directory(&dir.0).unwrap(),
        build_snapshot(&[], LIMITS, FormatPolicy::AllowDraft).unwrap()
    );
}

#[test]
fn rejects_links_at_the_root_in_ancestors_and_inside_the_tree() {
    let dir = PrivateDir::new();
    let root = dir.0.join("town");
    fs::create_dir_all(root.join("sub")).unwrap();
    fs::write(root.join("page"), b"page").unwrap();
    symlink("town", dir.0.join("alias")).unwrap();
    for path in ["alias", "alias/", "alias/sub", "town/page"] {
        assert!(import_directory(&dir.0.join(path)).is_err());
    }
    let link = root.join("sub/.link");
    for target in ["../page", "../..", "absent"] {
        symlink(target, &link).unwrap();
        assert_eq!(
            import_directory(&root).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        fs::remove_file(&link).unwrap();
    }

    let parent = open_root(&root).unwrap();
    let observed = statat(&parent, "page", AtFlags::SYMLINK_NOFOLLOW).unwrap();
    fs::rename(root.join("page"), dir.0.join("outside")).unwrap();
    symlink("../outside", root.join("page")).unwrap();
    assert!(open_child(&parent, "page", FileType::from_raw_mode(observed.st_mode)).is_err());
}

#[test]
fn rejects_special_files_and_invalid_names_instead_of_skipping_them() {
    let dir = PrivateDir::new();
    fs::write(dir.0.join("page"), b"valid").unwrap();
    for name in ["with space", "cOn.txt", "trailing."] {
        let path = dir.0.join(name);
        fs::write(&path, b"invalid").unwrap();
        let error = import_directory(&dir.0).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidData);
        assert!(!error.to_string().contains(name));
        fs::remove_file(path).unwrap();
    }
    let _socket = UnixListener::bind(dir.0.join("socket")).unwrap();
    assert_eq!(
        import_directory(&dir.0).unwrap_err().kind(),
        ErrorKind::Unsupported
    );
}

#[cfg(target_os = "linux")]
#[test]
fn refuses_fifos_non_utf8_and_case_collisions() {
    use std::ffi::OsStr;
    use std::os::unix::ffi::OsStrExt;

    let dir = PrivateDir::new();
    let fifo = dir.0.join("pipe");
    rustix::fs::mkfifoat(rustix::fs::CWD, fifo.as_path(), rustix::fs::Mode::RUSR).unwrap();
    assert_eq!(
        import_directory(&dir.0).unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    fs::remove_file(fifo).unwrap();
    let invalid = dir.0.join(OsStr::from_bytes(b"name\xff"));
    fs::write(&invalid, b"").unwrap();
    assert_eq!(
        import_directory(&dir.0).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    fs::remove_file(invalid).unwrap();
    fs::write(dir.0.join("Notes"), b"").unwrap();
    fs::create_dir(dir.0.join("notes")).unwrap();
    assert_eq!(
        import_directory(&dir.0).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    let root = open_root(&dir.0).unwrap();
    assert!(matches!(
        Scan::read(&root, PREVIEW, &|path, _| Ok(path != "notes")),
        Err(ScanError { path, source })
            if (path == Path::new("notes") || path == Path::new("Notes"))
                && source.kind() == ErrorKind::InvalidData
    ));
}

#[test]
fn an_unreadable_entry_fails_the_whole_import() {
    let dir = PrivateDir::new();
    fs::write(dir.0.join("page"), b"valid").unwrap();
    let private = dir.0.join(".private");
    let write_only = File::create(&private).unwrap();
    let mut remaining = LIMITS;
    assert!(read_file(&write_only, 0, &mut remaining).is_err());
    fs::set_permissions(&private, fs::Permissions::from_mode(0o000)).unwrap();
    // Privileged test runners can read a mode-000 file.
    if File::open(private).is_err() {
        assert_eq!(
            import_directory(&dir.0).unwrap_err().kind(),
            ErrorKind::PermissionDenied
        );
    }
}

#[test]
fn denial_on_the_second_pass_is_not_an_absent_name_even_for_privileged_runners() {
    let dir = PrivateDir::new();
    fs::create_dir(dir.0.join("pages")).unwrap();
    fs::write(dir.0.join("pages/map"), b"map").unwrap();
    let root = open_root(&dir.0).unwrap();
    let seen = std::cell::Cell::new(false);
    let scan = Scan::read(&root, PREVIEW, &|path, _| {
        if path == "pages/map" && seen.replace(true) {
            return Err(ErrorKind::PermissionDenied.into());
        }
        Ok(true)
    });
    assert!(matches!(scan, Err(ScanError { path, source })
        if path == Path::new("pages/map") && source.kind() == ErrorKind::PermissionDenied));
}

#[test]
fn rejects_growth_short_reads_and_changes_between_passes() {
    let dir = PrivateDir::new();
    let page = dir.0.join("page");
    fs::write(&page, b"1890").unwrap();
    let root = open_root(&dir.0).unwrap();
    let mut scan = Scan::collect(&root, PREVIEW, &include_all).unwrap();
    fs::write(&page, b"1891").unwrap();
    // Model a filesystem on which both writes have the same timestamps.
    scan.inputs.get_mut("page").unwrap().stat =
        statat(&root, "page", AtFlags::SYMLINK_NOFOLLOW).unwrap();
    assert_eq!(
        scan.verify(&root, &include_all).unwrap_err().path,
        Path::new("page")
    );

    let inputs = Scan::collect(&root, PREVIEW, &include_all).unwrap();
    fs::write(dir.0.join("replacement"), b"1891").unwrap();
    fs::rename(dir.0.join("replacement"), &page).unwrap();
    assert!(inputs.verify(&root, &include_all).is_err());

    for new_bytes in [b"longer".as_slice(), b"x"] {
        let opened = File::open(&page).unwrap();
        let size = fstat(&opened).unwrap().st_size;
        fs::write(&page, new_bytes).unwrap();
        let mut remaining = LIMITS;
        assert_eq!(
            read_file(&opened, size, &mut remaining).unwrap_err().kind(),
            ErrorKind::InvalidData
        );
    }
    let inputs = Scan::collect(&root, PREVIEW, &include_all).unwrap();
    fs::remove_file(&page).unwrap();
    assert_eq!(
        inputs.verify(&root, &include_all).unwrap_err().path,
        Path::new("page")
    );
}

#[test]
fn bounds_files_and_total_input_before_deduplication() {
    let dir = PrivateDir::new();
    let root = open_root(&dir.0).unwrap();
    fs::create_dir(dir.0.join("town")).unwrap();
    fs::write(dir.0.join("town/a"), b"xx").unwrap();
    fs::hard_link(dir.0.join("town/a"), dir.0.join("town/b")).unwrap();
    let mut limits = PREVIEW;
    limits.included = SnapshotLimits {
        max_entries: 3,
        max_content_bytes: 4,
    };
    assert!(Scan::collect(&root, limits, &include_all).is_ok());
    limits.included.max_entries = 2;
    assert!(Scan::collect(&root, limits, &include_all).is_err());
    limits.included.max_entries = 3;
    limits.included.max_content_bytes = 3;
    assert!(
        matches!(Scan::collect(&root, limits, &include_all), Err(e) if e.source.kind() == ErrorKind::FileTooLarge)
    );
    File::create(dir.0.join("large"))
        .unwrap()
        .set_len(STORE_BYTES + 1)
        .unwrap();
    assert_eq!(
        import_directory(&dir.0).unwrap_err().kind(),
        ErrorKind::FileTooLarge
    );
}

#[test]
fn object_framing_must_fit_even_when_the_content_fits_exactly() {
    let dir = PrivateDir::new();
    let file = File::create(dir.0.join("map.bin")).unwrap();
    file.set_len(STORE_BYTES).unwrap();
    // Give each sparse part a distinct first byte so none deduplicate.
    for (index, offset) in (0..STORE_BYTES).step_by(MAX_DATA_BYTES).enumerate() {
        file.write_all_at(&[index as u8], offset).unwrap();
    }
    drop(file);
    assert_eq!(
        import_directory(&dir.0).unwrap_err().kind(),
        ErrorKind::FileTooLarge
    );
}

#[test]
fn bounds_width_and_depth_during_traversal() {
    let dir = PrivateDir::new();
    let deep = dir.0.join("a/".repeat(MAX_PATH_COMPONENTS));
    let branch = dir.0.join("a/".repeat(MAX_PATH_COMPONENTS - 1)).join("b");
    fs::create_dir_all(&deep).unwrap();
    fs::create_dir_all(&branch).unwrap();
    let deep_path = vec!["a"; MAX_PATH_COMPONENTS].join("/");
    let mut branch_parts = vec!["a"; MAX_PATH_COMPONENTS - 1];
    branch_parts.push("b");
    let branch_path = branch_parts.join("/");
    assert_eq!(
        import_directory(&dir.0).unwrap(),
        build_snapshot(
            &[
                SnapshotEntry::Directory { path: &deep_path },
                SnapshotEntry::Directory { path: &branch_path },
            ],
            LIMITS,
            FormatPolicy::AllowDraft,
        )
        .unwrap()
    );
    fs::write(deep.join("page"), b"").unwrap();
    assert!(Scan::collect(&open_root(&dir.0).unwrap(), PREVIEW, &include_all).is_err());
    // Remove the deep chain bottom-up so `PrivateDir::drop` does not open
    // O(depth) descriptors via `fs::remove_dir_all` under tight FD limits.
    fs::remove_file(deep.join("page")).unwrap();
    fs::remove_dir(&branch).unwrap();
    for depth in (1..=MAX_PATH_COMPONENTS).rev() {
        fs::remove_dir(dir.0.join("a/".repeat(depth))).unwrap();
    }

    let wide = PrivateDir::new();
    for i in 0..=MAX_ENTRIES {
        fs::write(wide.0.join(i.to_string()), b"").unwrap();
    }
    assert!(Scan::collect(&open_root(&wide.0).unwrap(), PREVIEW, &include_all).is_err());
}
