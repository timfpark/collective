use std::collections::{BTreeMap, BTreeSet};

use collective_fs::draft::decode_entity;
use collective_fs::draft::directory::{Directory, EntryKind, MAX_ENTRIES};
use collective_fs::draft::file::{FILE_V1, File, MAX_DATA_BYTES, MAX_INLINE_BYTES};
use collective_fs::draft::snapshot::{Snapshot, SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_object::{
    Cid, FormatPolicy, ObjectBounds, ObjectError, ObjectRef, verify_and_decode_envelope,
};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const LIMITS: SnapshotLimits = SnapshotLimits {
    max_entries: 512,
    max_content_bytes: 3 * 1024 * 1024,
};

fn file<'a>(path: &'a str, bytes: &'a [u8]) -> SnapshotEntry<'a> {
    SnapshotEntry::File { path, bytes }
}

fn dir(path: &str) -> SnapshotEntry<'_> {
    SnapshotEntry::Directory { path }
}

fn archive<'a>(page: &'a [u8], map: &'a [u8]) -> [SnapshotEntry<'a>; 7] {
    [
        file("town-history/page-07.txt", page),
        dir("atlas/empty"),
        file("town-history/blank.txt", b""),
        file("atlas/world.bin", map),
        dir("town-history/empty"),
        file("town-history/page-08.txt", b"1890"),
        dir("town-history"),
    ]
}

// Visit parents first. Each object must be needed, unique and verified,
// and no required link may remain outstanding after the last object.
fn verify(snapshot: &Snapshot) -> BTreeMap<Cid, &[u8]> {
    assert!(snapshot.root().is_public());
    let mut pending = BTreeSet::from([snapshot.root().cid().clone()]);
    let mut objects = BTreeMap::new();
    for object in snapshot.objects().iter().rev() {
        let (cid, raw) = (object.cid(), object.raw_bytes());
        assert!(pending.remove(cid));
        let envelope =
            verify_and_decode_envelope(cid, raw, &ObjectBounds::DRAFT_DEFAULT, DRAFT).unwrap();
        pending.extend(envelope.links().iter().cloned());
        assert!(objects.insert(cid.clone(), raw).is_none());
    }
    assert!(pending.is_empty());
    objects
}

fn directory(objects: &BTreeMap<Cid, &[u8]>, reference: &ObjectRef) -> Directory {
    Directory::decode(reference, objects[reference.cid()], DRAFT).unwrap()
}

fn read_file(objects: &BTreeMap<Cid, &[u8]>, reference: &ObjectRef) -> File {
    decode_entity(reference, objects[reference.cid()], &[FILE_V1], DRAFT).unwrap()
}

fn child<'a>(parent: &'a Directory, name: &str, kind: EntryKind) -> &'a ObjectRef {
    let entry = parent.lookup(name).unwrap().unwrap();
    assert_eq!(entry.kind, kind);
    assert!(entry.child.is_public());
    &entry.child
}

#[test]
fn replay_and_permutation_produce_one_closed_batch_with_shared_children() {
    let mut map = vec![0x80; 2 * MAX_DATA_BYTES];
    map.extend_from_slice(&[0, 0xff]);
    let mut entries = archive(b"1890", &map);
    let snapshot = build_snapshot(&entries, LIMITS, DRAFT).unwrap();
    assert_eq!(snapshot, build_snapshot(&entries, LIMITS, DRAFT).unwrap());
    entries.reverse();
    assert_eq!(snapshot, build_snapshot(&entries, LIMITS, DRAFT).unwrap());

    let objects = verify(&snapshot);
    let root = directory(&objects, snapshot.root());
    let town = directory(&objects, child(&root, "town-history", EntryKind::Directory));
    let atlas = directory(&objects, child(&root, "atlas", EntryKind::Directory));
    let empty = child(&town, "empty", EntryKind::Directory);
    assert_eq!(empty, child(&atlas, "empty", EntryKind::Directory));
    assert!(directory(&objects, empty).entries().is_empty());

    let page = child(&town, "page-07.txt", EntryKind::File);
    assert_eq!(page, child(&town, "page-08.txt", EntryKind::File));
    assert_eq!(
        read_file(&objects, page).inline_bytes(),
        Some(b"1890".as_slice())
    );
    let blank = read_file(&objects, child(&town, "blank.txt", EntryKind::File));
    assert_eq!(blank.inline_bytes(), Some(b"".as_slice()));

    let world = read_file(&objects, child(&atlas, "world.bin", EntryKind::File));
    assert_eq!(world.byte_len(), map.len() as u64);
    assert_eq!(world.parts().len(), 3);
    assert_eq!(world.parts()[0], world.parts()[1]);
    for (part, bytes) in world.parts().iter().zip(map.chunks(MAX_DATA_BYTES)) {
        let data = part.decode_data(objects[part.child.cid()], DRAFT).unwrap();
        assert_eq!(data.as_bytes(), bytes);
    }
}

#[test]
fn editing_one_page_changes_only_that_file_and_its_ancestors() {
    let before = build_snapshot(&archive(b"1890", b"atlas"), LIMITS, DRAFT).unwrap();
    let after = build_snapshot(&archive(b"1891", b"atlas"), LIMITS, DRAFT).unwrap();
    let old = verify(&before);
    let new = verify(&after);
    let old_root = directory(&old, before.root());
    let new_root = directory(&new, after.root());
    assert_eq!(
        child(&old_root, "atlas", EntryKind::Directory),
        child(&new_root, "atlas", EntryKind::Directory)
    );

    let old_town = directory(&old, child(&old_root, "town-history", EntryKind::Directory));
    let town = child(&new_root, "town-history", EntryKind::Directory);
    let new_town = directory(&new, town);
    for (name, kind) in [
        ("page-08.txt", EntryKind::File),
        ("blank.txt", EntryKind::File),
        ("empty", EntryKind::Directory),
    ] {
        assert_eq!(child(&old_town, name, kind), child(&new_town, name, kind));
    }
    let page = child(&new_town, "page-07.txt", EntryKind::File);
    assert_eq!(
        read_file(&new, page).inline_bytes(),
        Some(b"1891".as_slice())
    );
    assert_eq!(
        new.keys()
            .filter(|cid| !old.contains_key(*cid))
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([after.root().cid(), town.cid(), page.cid()])
    );
}

#[test]
fn inline_cutoff_is_inclusive_and_the_next_byte_requires_data() {
    let bytes = vec![0xfe; MAX_INLINE_BYTES + 1];
    let entries = [
        file("small", &bytes[..MAX_INLINE_BYTES]),
        file("large", &bytes),
    ];
    let snapshot = build_snapshot(&entries, LIMITS, DRAFT).unwrap();
    let objects = verify(&snapshot);
    let root = directory(&objects, snapshot.root());
    let small = read_file(&objects, child(&root, "small", EntryKind::File));
    assert_eq!(small.inline_bytes(), Some(&bytes[..MAX_INLINE_BYTES]));
    let large = read_file(&objects, child(&root, "large", EntryKind::File));
    assert_eq!(large.parts().len(), 1);
    let part = &large.parts()[0];
    let data = part.decode_data(objects[part.child.cid()], DRAFT).unwrap();
    assert_eq!(data.as_bytes(), bytes);
}

#[test]
fn invalid_paths_and_conflicts_never_yield_a_snapshot() {
    for path in [
        "",
        "/x",
        "x/",
        "x//y",
        "x/./y",
        "x/../y",
        "C:/x",
        "x\\y",
        "x/CON.txt",
        "x/a.",
        "x/\0",
        "x/%2f",
        &"a".repeat(256),
    ] {
        assert!(
            build_snapshot(&[dir(path)], LIMITS, DRAFT).is_err(),
            "{path:?}"
        );
    }
    for [a, b] in [
        [dir("a"), dir("a")],
        [file("a", b"x"), file("a", b"x")],
        [dir("a"), file("a", b"")],
        [file("a", b""), file("a/b", b"x")],
        [dir("a/b"), file("a", b"x")],
        [file("a/Notes", b""), dir("a/notes")],
        [dir("A/b"), dir("a/c")],
    ] {
        for pair in [[a, b], [b, a]] {
            assert!(build_snapshot(&pair, LIMITS, DRAFT).is_err());
        }
    }
}

#[test]
fn path_and_directory_limits_count_separators_components_and_aliases() {
    // 64 components and 4096 bytes including the separators.
    let longest = ("a".repeat(63) + "/").repeat(63) + &"b".repeat(64);
    let snapshot = build_snapshot(&[dir(&longest)], LIMITS, DRAFT).unwrap();
    assert_eq!(verify(&snapshot).len(), 65);
    assert!(build_snapshot(&[dir(&(longest + "x"))], LIMITS, DRAFT).is_err());
    let too_deep = "a/".repeat(64) + "b";
    assert!(build_snapshot(&[dir(&too_deep)], LIMITS, DRAFT).is_err());

    let names: Vec<_> = (0..=MAX_ENTRIES).map(|i| format!("atlas/{i}")).collect();
    let entries: Vec<_> = names.iter().map(|name| file(name, b"")).collect();
    let snapshot = build_snapshot(&entries[..MAX_ENTRIES], LIMITS, DRAFT).unwrap();
    assert_eq!(verify(&snapshot).len(), 3);
    assert!(build_snapshot(&entries, LIMITS, DRAFT).is_err());
}

#[test]
fn budgets_count_implicit_parents_and_repeated_content_but_not_the_root() {
    let mut limits = SnapshotLimits {
        max_entries: 0,
        max_content_bytes: 0,
    };
    let empty = build_snapshot(&[], limits, DRAFT).unwrap();
    assert!(
        directory(&verify(&empty), empty.root())
            .entries()
            .is_empty()
    );
    assert!(matches!(
        build_snapshot(&[], limits, FormatPolicy::DurableOnly),
        Err(ObjectError::UnsupportedCidVersion { .. })
    ));

    let entries = [file("a/b", b"xx"), file("a/c", b"xx")];
    limits.max_content_bytes = 4;
    limits.max_entries = 2;
    assert!(build_snapshot(&entries, limits, DRAFT).is_err());
    limits.max_entries = 3;
    let snapshot = build_snapshot(&entries, limits, DRAFT).unwrap();
    assert_eq!(verify(&snapshot).len(), 3);
    limits.max_content_bytes = 3;
    assert!(build_snapshot(&entries, limits, DRAFT).is_err());
}
