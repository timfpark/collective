use std::fs;
use std::os::unix::fs::symlink;

use super::*;
use crate::control::PrivateDir;

mod review;

fn fixture() -> (PrivateDir, Registry) {
    let dir = PrivateDir::new();
    let account = dir.0.join("account");
    fs::create_dir(&account).unwrap();
    fs::create_dir(dir.0.join("town")).unwrap();
    (dir, Registry::new(&account).unwrap())
}

// Inject the physical caller directory without changing the test process's cwd.
fn at(path: impl AsRef<Path>) -> Directory {
    Directory::open(path.as_ref()).unwrap()
}

#[test]
fn empty_and_existing_folders_need_no_marker_or_session() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    registry.bind(at(&town), &[]).unwrap();
    assert!(fs::read_dir(&town).unwrap().next().is_none());
    let here = registry.resolve(&at(&town)).unwrap().unwrap();
    assert_eq!(here.root(), town);
    assert_eq!(here.relative_dir, "");

    let other = dir.0.join("township");
    let nested = other.join("pages/drafts");
    fs::create_dir_all(&nested).unwrap();
    fs::write(other.join("page"), b"1890").unwrap();
    fs::write(nested.join(".collective"), b"root=town\nexclude=page").unwrap();
    assert!(registry.resolve(&at(&nested)).unwrap().is_none());
    registry.bind(at(&other), &[]).unwrap();
    let here = registry.resolve(&at(&nested)).unwrap().unwrap();
    assert_eq!(here.root(), other);
    assert_eq!(here.relative_dir, "pages/drafts");
    assert!(here.exclusions().is_empty());
    assert!(!here.is_excluded("page").unwrap());
    assert_eq!(fs::read(other.join("page")).unwrap(), b"1890");
    assert_eq!(fs::read_dir(&other).unwrap().count(), 2);
    assert_eq!(fs::read_dir(&nested).unwrap().count(), 1);

    fs::write(town.join("new"), b"edit").unwrap();
    assert_eq!(registry.resolve(&at(&town)).unwrap().unwrap().root(), town);
    assert!(registry.resolve(&at(&dir.0)).unwrap().is_none());
    assert!(
        registry
            .resolve(&Directory::current().unwrap())
            .unwrap()
            .is_none()
    );
}

#[test]
fn rejects_overlap_in_both_directions_even_below_an_exclusion() {
    let (dir, mut registry) = fixture();
    let root = dir.0.join("town/pages");
    let child = root.join("drafts");
    fs::create_dir_all(&child).unwrap();
    registry.bind(at(&root), &["drafts"]).unwrap();
    for path in [&root, &child, &dir.0.join("town")] {
        assert!(matches!(
            registry.bind(at(path), &[]),
            Err(Error::Overlap { existing, proposed }) if existing == root && proposed == *path
        ));
    }
    assert_eq!(registry.resolve(&at(child)).unwrap().unwrap().root(), root);
}

#[test]
fn multiple_enclosing_records_are_not_a_nearest_root_search() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    let pages = town.join("pages");
    fs::create_dir(&pages).unwrap();
    registry.bind(at(&town), &[]).unwrap();
    // Inject conflicting state that normal registration would have refused.
    let mut other = Registry::new(&dir.0.join("account")).unwrap();
    other.bind(at(&pages), &[]).unwrap();
    registry.bindings.extend(other.bindings);
    assert!(matches!(
        registry.resolve(&at(&pages)),
        Err(Error::Ambiguous { first, second }) if first == town && second == pages
    ));
}

#[test]
fn a_move_or_empty_mount_point_is_not_a_new_or_cleared_folder() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    let moved = dir.0.join("moved");
    fs::create_dir(town.join("pages")).unwrap();
    let caller = at(&town);
    registry.bind(at(&town), &[]).unwrap();
    fs::rename(&town, &moved).unwrap();
    assert!(matches!(
        registry.resolve(&caller),
        Err(Error::Inaccessible { path, source })
            if path == town && source.kind() == io::ErrorKind::NotFound
    ));
    assert!(matches!(
        registry.resolve(&at(moved.join("pages"))),
        Err(Error::Inaccessible { path, .. }) if path == town
    ));

    // Model the empty directory exposed when a volume goes away.
    fs::create_dir(&town).unwrap();
    assert!(matches!(
        registry.resolve(&at(&town)),
        Err(Error::Changed(path)) if path == town
    ));
    assert!(registry.bind(at(&town), &[]).is_err());
    fs::remove_dir(&town).unwrap();
    fs::rename(&moved, &town).unwrap();
    assert_eq!(registry.resolve(&caller).unwrap().unwrap().root(), town);
    assert!(registry.resolve(&at(&dir.0)).unwrap().is_none());
}

#[test]
fn swaps_to_links_fail_even_when_the_target_is_the_original_directory() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    let pages = town.join("pages");
    let nested = pages.join("draft");
    fs::create_dir_all(&nested).unwrap();
    let caller = at(&nested);
    let root = at(&town);
    registry.bind(at(&town), &[]).unwrap();
    let folder = registry.resolve(&caller).unwrap().unwrap();

    fs::rename(&pages, town.join("original")).unwrap();
    symlink("original", &pages).unwrap();
    assert!(Directory::open(&nested).is_err());
    assert!(registry.resolve(&caller).is_err());
    assert!(folder.is_excluded("pages/draft/page").is_err());

    fs::rename(&town, dir.0.join("original")).unwrap();
    symlink("original", &town).unwrap();
    assert!(registry.resolve(&root).is_err());
    assert!(folder.is_excluded("new").is_err());
}

#[test]
fn account_state_must_stay_separate_even_with_exclusions_or_links() {
    let (dir, mut registry) = fixture();
    let account = dir.0.join("account");
    let town = dir.0.join("town");
    fs::create_dir(account.join("records")).unwrap();
    fs::write(account.join("state"), b"private").unwrap();
    for path in [&dir.0, &account, &account.join("records")] {
        assert!(matches!(
            registry.bind(at(path), &["account"]),
            Err(Error::Overlap { .. })
        ));
    }
    symlink(&account, town.join("alias")).unwrap();
    fs::hard_link(account.join("state"), town.join("linked")).unwrap();
    assert!(Registry::new(&town.join("alias")).is_err());
    assert!(registry.bind(at(&town), &["alias/state"]).is_err());
    registry.bind(at(&town), &["notes"]).unwrap();
    let folder = registry.resolve(&at(&town)).unwrap().unwrap();
    symlink(&account, town.join("notes")).unwrap();
    for path in ["alias", "alias/state", "linked", "notes", "notes/state"] {
        assert!(folder.is_excluded(path).is_err(), "{path}");
    }
    let empty = Registry::new(&account).unwrap();
    fs::rename(&account, town.join("moved")).unwrap();
    assert!(matches!(
        registry.resolve(&at(&dir.0)),
        Err(Error::Inaccessible { path, source })
            if path == account && source.kind() == io::ErrorKind::NotFound
    ));
    assert!(matches!(
        empty.resolve(&at(&dir.0)),
        Err(Error::Inaccessible { path, source })
            if path == account && source.kind() == io::ErrorKind::NotFound
    ));
    // Also catch a move after the account location check but before descent.
    assert!(
        folder
            .binding
            .root
            .inspect("moved/state", &registry.account)
            .is_err()
    );
    fs::create_dir(&account).unwrap();
    assert!(matches!(
        registry.resolve(&at(&dir.0)),
        Err(Error::Changed(path)) if path == account
    ));
    assert!(matches!(
        empty.resolve(&at(&dir.0)),
        Err(Error::Changed(path)) if path == account
    ));
    assert!(registry.resolve(&at(&town)).is_err());
    assert!(folder.is_excluded("moved/state").is_err());
    fs::remove_dir(&account).unwrap();
    symlink(town.join("moved"), &account).unwrap();
    assert!(registry.resolve(&at(&dir.0)).is_err());
    assert!(empty.resolve(&at(&dir.0)).is_err());
    assert_eq!(fs::read(town.join("moved/state")).unwrap(), b"private");
}

#[test]
fn exclusions_are_fixed_exact_and_relative_to_the_whole_folder() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    fs::create_dir_all(town.join("pages/cache")).unwrap();
    fs::write(town.join("notes.txt"), b"note").unwrap();
    fs::write(town.join(".gitignore"), b"pages/\n*.swp\n").unwrap();
    let exclusions = ["notes.txt", "pages/cache", ".later"];
    registry.bind(at(&town), &exclusions).unwrap();
    fs::create_dir(town.join(".later")).unwrap();
    fs::write(town.join(".later/new"), b"later").unwrap();
    let folder = registry.resolve(&at(town.join("pages"))).unwrap().unwrap();
    assert_eq!(folder.exclusions(), exclusions);
    for path in [
        "notes.txt",
        "pages/cache",
        "pages/cache/a/page",
        ".later/new",
    ] {
        assert!(folder.is_excluded(path).unwrap(), "{path}");
    }
    for path in [
        "notes.txt.old",
        "Notes.txt",
        "pages/notes.txt",
        "pages",
        "pages/cache2",
        "cache",
        ".gitignore",
        ".git/config",
        ".page.swp",
    ] {
        assert!(!folder.is_excluded(path).unwrap(), "{path}");
    }
    fs::remove_file(town.join("notes.txt")).unwrap();
    assert!(folder.is_excluded("notes.txt").unwrap());
}

#[test]
fn invalid_or_ambiguous_inputs_never_install_a_partial_binding() {
    let (dir, mut registry) = fixture();
    let town = dir.0.join("town");
    let invalid = [
        "",
        ".",
        "..",
        "/page",
        "C:/page",
        "a\\b",
        "a//b",
        "a/",
        "./a",
        "a/./b",
        "a/../b",
        "a/%2E",
        "a/\0",
        "A/bad name",
        "*.txt",
        "NUL.txt",
        "a b",
        "a.",
    ];
    for path in invalid {
        for prior in ["first", "a"] {
            assert!(
                matches!(
                    registry.bind(at(&town), &[prior, path]),
                    Err(Error::UnsafePath)
                ),
                "{prior}, {path}"
            );
        }
    }
    assert!(registry.resolve(&at(&town)).unwrap().is_none());
    for pair in [
        ["a", "a"],
        ["a", "a/b"],
        ["a/b", "a"],
        ["a", "A"],
        ["a/b", "A/c"],
    ] {
        assert!(matches!(
            registry.bind(at(&town), &pair),
            Err(Error::ConflictingExclusions)
        ));
    }
    registry.bind(at(&town), &["a"]).unwrap();
    let folder = registry.resolve(&at(&town)).unwrap().unwrap();
    for path in invalid {
        assert!(matches!(folder.is_excluded(path), Err(Error::UnsafePath)));
    }
    let unsafe_dir = town.join("bad name");
    fs::create_dir(&unsafe_dir).unwrap();
    assert!(matches!(
        registry.resolve(&at(unsafe_dir)),
        Err(Error::UnsafePath)
    ));
    for path in [Path::new("town"), &town.join("../town"), &town.join(".")] {
        assert!(matches!(Directory::open(path), Err(Error::UnsafePath)));
    }
}
