#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::fs::{self, File, Permissions};
use std::io::{ErrorKind, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::Path;

use collective_storage::{LocalStoreError, ProtectionError};
use collective_storage_fs::{FsLocalStore, PrivateDirectory};
use rustix::io::{FdFlags, fcntl_getfd};

#[test]
fn an_insecure_anchor_or_a_link_in_its_path_is_never_trusted() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().canonicalize().unwrap();
    let trusted = File::open(&path).unwrap();
    trusted
        .set_permissions(Permissions::from_mode(0o755))
        .unwrap();
    assert!(
        PrivateDirectory::anchor(&path, &trusted)
            .is_err_and(|e| e.kind() == ErrorKind::PermissionDenied)
    );
    trusted
        .set_permissions(Permissions::from_mode(0o700))
        .unwrap();
    symlink(&path, path.join("redirect")).unwrap();
    fs::create_dir(path.join("child")).unwrap();
    let child = File::open(path.join("child")).unwrap();
    child
        .set_permissions(Permissions::from_mode(0o700))
        .unwrap();
    assert!(PrivateDirectory::anchor(&path.join("redirect/child"), &child).is_err());
}

fn fixture(test: impl FnOnce(&Path, PrivateDirectory)) {
    let temp = tempfile::Builder::new()
        .permissions(Permissions::from_mode(0o700))
        .tempdir()
        .unwrap();
    let root = temp.path().canonicalize().unwrap();
    let trusted = File::open(&root).unwrap();
    let opened = PrivateDirectory::anchor(&root, &trusted);
    // A CI container may supply only a virtual or volatile filesystem.
    #[cfg(target_os = "linux")]
    if matches!(
        nix::sys::statfs::fstatfs(&trusted)
            .unwrap()
            .filesystem_type(),
        nix::sys::statfs::OVERLAYFS_SUPER_MAGIC | nix::sys::statfs::TMPFS_MAGIC
    ) {
        assert!(opened.is_err_and(|e| e.kind() == ErrorKind::Unsupported));
        return;
    }
    test(&root, opened.unwrap());
}

#[test]
fn exclusive_creation_is_private_from_the_start_and_reopen_never_initializes() {
    fixture(|root, account| {
        assert!(
            account
                .open_dir("store")
                .is_err_and(|e| e.kind() == ErrorKind::NotFound)
        );
        let store = account.create_dir("store").unwrap();
        assert_eq!(
            fs::metadata(root.join("store")).unwrap().mode() & 0o7777,
            0o700
        );
        assert!(account.create_dir("store").is_err());
        assert!(
            store
                .open_file("data")
                .is_err_and(|e| e.kind() == ErrorKind::NotFound)
        );
        let mut data = store.create_file("data").unwrap();
        assert_eq!(data.metadata().unwrap().mode() & 0o7777, 0o600);
        assert!(fcntl_getfd(&data).unwrap().contains(FdFlags::CLOEXEC));
        data.write_all(b"keep").unwrap();
        assert!(store.create_file("data").is_err());
        let reopened = account.open_dir("store").unwrap();
        reopened.recheck_file("data", &data).unwrap();
        assert_eq!(fs::read(root.join("store/data")).unwrap(), b"keep");
        for name in ["", ".", "..", "/file", "../escape", "nested/file", "a\0b"] {
            assert!(
                store
                    .create_file(name)
                    .is_err_and(|e| e.kind() == ErrorKind::InvalidInput)
            );
        }
    });
}

#[test]
fn permissions_links_and_replaced_names_invalidate_open_handles() {
    fixture(|root, account| {
        let store = account.create_dir("store").unwrap();
        let path = root.join("store");
        let data = store.create_file("data").unwrap();
        symlink("data", path.join("link")).unwrap();
        symlink("store", root.join("alias")).unwrap();
        assert!(store.open_file("link").is_err());
        assert!(account.open_dir("alias").is_err());
        assert!(
            PrivateDirectory::anchor(&root.join("alias"), &File::open(&path).unwrap()).is_err()
        );
        fs::hard_link(path.join("data"), path.join("another")).unwrap();
        assert!(store.open_file("data").is_err());
        fs::remove_file(path.join("another")).unwrap();

        fs::rename(path.join("data"), path.join("old")).unwrap();
        let replacement = store.create_file("data").unwrap();
        assert!(store.recheck_file("data", &data).is_err());
        replacement
            .set_permissions(Permissions::from_mode(0o640))
            .unwrap();
        assert!(store.open_file("data").is_err());
        fs::set_permissions(&path, Permissions::from_mode(0o750)).unwrap();
        assert!(account.open_dir("store").is_err());
        assert!(store.create_file("other").is_err());
        assert!(!path.join("other").exists());
    });
}

#[test]
fn missing_or_substituted_directories_cannot_redirect_staging_writes() {
    fixture(|root, account| {
        let staging = account
            .create_dir("store")
            .unwrap()
            .create_dir("stage")
            .unwrap();
        let trusted = File::open(root.join("store")).unwrap();
        fs::rename(root.join("store"), root.join("moved")).unwrap();
        assert!(PrivateDirectory::anchor(&root.join("store"), &trusted).is_err());
        assert!(staging.create_file("record").is_err());
        account
            .create_dir("store")
            .unwrap()
            .create_dir("stage")
            .unwrap();
        assert!(PrivateDirectory::anchor(&root.join("store"), &trusted).is_err());
        assert!(staging.create_file("record").is_err());
        assert!(!root.join("store/stage/record").exists());
        assert!(!root.join("moved/stage/record").exists());
    });
}

#[test]
fn inspected_locations_bind_the_prefix_and_only_prepare_creates_children() {
    fixture(|root, anchor| {
        let path = root.join("parent/account");
        let checked = anchor.inspect_descendant(&path).unwrap();
        assert!(checked.existing().unwrap().is_none());
        assert!(!root.join("parent").exists());
        let account = checked.prepare().unwrap();
        assert_eq!(
            root.join("parent").metadata().unwrap().mode() & 0o7777,
            0o700
        );
        assert_eq!(path.metadata().unwrap().mode() & 0o7777, 0o700);
        assert!(account.is_empty().unwrap());
        let held = FsLocalStore::lock(&account).unwrap();
        assert!(!held.has_store().unwrap());
        let reopened = anchor
            .inspect_descendant(&path)
            .unwrap()
            .existing()
            .unwrap()
            .unwrap();
        assert_eq!(
            FsLocalStore::lock(&reopened).err(),
            Some(LocalStoreError::Busy)
        );
        drop(held);
        account.create_file("reserve").unwrap();
        let held = FsLocalStore::lock(&reopened).unwrap();
        assert_eq!(
            held.has_store(),
            Err(ProtectionError::IncompleteCreation.into())
        );
        assert!(path.join("reserve").exists());
    });
}

#[test]
fn setup_rejects_redirection_and_replacements_during_review() {
    fixture(|root, account| {
        let parent = account.create_dir("parent").unwrap();
        let path = root.join("parent/new");
        let checked = account.inspect_descendant(&path).unwrap();
        fs::rename(root.join("parent"), root.join("moved")).unwrap();
        account.create_dir("parent").unwrap();
        assert!(checked.prepare().is_err());
        assert!(parent.recheck().is_err());
        assert!(!path.exists() && !root.join("moved/new").exists());
        let checked = account.inspect_descendant(&path).unwrap();
        symlink("../moved", &path).unwrap();
        assert!(checked.existing().is_err());
        assert!(checked.prepare().is_err());
        assert!(account.inspect_descendant(&path.join("new")).is_err());
        assert!(
            account
                .inspect_descendant(&root.join("absent/../store"))
                .is_err()
        );
        assert!(account.inspect_descendant(root.parent().unwrap()).is_err());
    });
}

#[cfg(target_os = "macos")]
#[test]
fn an_extended_acl_is_not_hidden_by_an_owner_only_mode() {
    fixture(|root, account| {
        let file = account.create_file("empty").unwrap();
        let status = std::process::Command::new("/bin/chmod")
            .args(["+a", "everyone allow read"])
            .arg(root.join("empty"))
            .status()
            .unwrap();
        assert!(status.success());
        assert_eq!(file.metadata().unwrap().mode() & 0o7777, 0o600);
        assert!(
            account
                .open_file("empty")
                .is_err_and(|e| e.kind() == ErrorKind::PermissionDenied)
        );
    });
}
