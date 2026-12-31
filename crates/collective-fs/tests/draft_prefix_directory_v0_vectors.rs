//! Independent prefix bytes, checked routes and snapshot-bound listing windows.

mod support;

use std::cell::Cell;
use std::collections::BTreeMap;

use collective_fs::EntityError;
use collective_fs::draft::catalog::{Edit, Layout, PAGE_SIZE, Reader};
use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind};
use collective_fs::draft::reader::ReadError;
use collective_object::{Cid, EncodedObject, FormatPolicy, ObjectError, ObjectKey, ObjectRef};
use serde_json::Value;
use support::{DRAFT, assert_step_six_error, read_vector, ready, vectors};

const FORMAT: &str = "draft-prefix-directory-v0";
type Store = BTreeMap<Cid, Vec<u8>>;
type Snapshot = (ObjectRef, Store);

fn reader(
    root: &ObjectRef,
    store: &Store,
) -> Reader<impl AsyncFnMut(&Cid) -> Result<Vec<u8>, &'static str>> {
    Reader::new(Layout::Prefix, root.clone(), DRAFT, async |cid| {
        store.get(cid).cloned().ok_or("unavailable")
    })
    .unwrap()
}

fn entries(row: &Value) -> Vec<DirectoryEntry> {
    let child = ObjectRef::public(Cid::from_text(row["entry_cid"].as_str().unwrap()).unwrap());
    let kind = match row["kind"].as_str().unwrap() {
        "file" => EntryKind::File,
        "directory" => EntryKind::Directory,
        other => panic!("unknown kind {other}"),
    };
    row["names"]
        .as_array()
        .unwrap()
        .iter()
        .map(|name| DirectoryEntry {
            name: name.as_str().unwrap().into(),
            child: child.clone(),
            kind,
        })
        .collect()
}

#[test]
fn exact_pages_and_bad_routes_are_checked_before_the_first_window() {
    let (dir, manifest) = vectors(FORMAT);
    let key = ObjectKey::from_array([0; 32]);
    let mut store = Store::new();
    for group in ["valid", "boundary", "pages", "malformed", "unsupported"] {
        for row in manifest[group].as_array().unwrap() {
            let (reference, raw, _) = read_vector(&dir, row, &key);
            store.insert(reference.into_cid(), raw);
        }
    }
    for group in ["valid", "boundary", "malformed", "unsupported"] {
        for row in manifest[group].as_array().unwrap() {
            let id = row["id"].as_str().unwrap();
            let root = ObjectRef::public(Cid::from_text(row["cid"].as_str().unwrap()).unwrap());
            let mut read = reader(&root, &store);
            let mut cursor = ready(read.list("")).unwrap();
            if matches!(group, "malformed" | "unsupported") {
                let ReadError::Entity { source, .. } = ready(cursor.next()).expect_err(id) else {
                    panic!("{id}: expected an entity error");
                };
                assert_step_six_error(row, source);
                if let Some(name) = row["proof"].as_str() {
                    assert!(
                        matches!(
                            ready(reader(&root, &store).lookup(name)),
                            Err(ReadError::Entity { .. })
                        ),
                        "{id}"
                    );
                }
                continue;
            }
            let mut expected = entries(row);
            for window in expected.chunks(PAGE_SIZE) {
                assert_eq!(ready(cursor.next()).expect(id), Some(window), "{id}");
            }
            assert_eq!(ready(cursor.next()).expect(id), None, "{id}");
            expected.reverse();
            let batch = Layout::Prefix.encode(expected, DRAFT).expect(id);
            assert_eq!(batch.last().unwrap().public_ref(), root, "{id}");
            for page in batch {
                assert_eq!(page.raw_bytes(), store[page.cid()], "{id}");
                assert!(matches!(
                    Directory::decode(&page.public_ref(), page.raw_bytes(), DRAFT),
                    Err(EntityError::UnsupportedSchema { .. })
                ));
            }
        }
    }
    assert!(
        Layout::Prefix
            .encode(vec![], FormatPolicy::DurableOnly)
            .is_err()
    );
}

fn snapshot(batch: Vec<EncodedObject>) -> Snapshot {
    let root = batch.last().unwrap().public_ref();
    (
        root,
        batch.into_iter().map(EncodedObject::into_parts).collect(),
    )
}

fn fresh(entries: &[DirectoryEntry]) -> Snapshot {
    snapshot(Layout::Prefix.encode(entries.to_vec(), DRAFT).unwrap())
}

fn edited((root, store): &Snapshot, edit: Edit) -> Snapshot {
    snapshot(ready(reader(root, store).edit("", edit)).unwrap())
}

#[test]
fn collisions_expand_and_collapse_canonically_and_never_hide_a_missing_page() {
    let (_, manifest) = vectors(FORMAT);
    let terminal = manifest["boundary"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["id"] == "terminal")
        .unwrap();
    let entries = entries(terminal);
    let mut extra = entries[0].clone();
    extra.name = terminal["overflow_name"].as_str().unwrap().into();
    let (root, mut store) = fresh(&entries);
    let mut read = reader(&root, &store);
    assert_eq!(ready(read.lookup("missing")), Ok(None));
    assert_eq!(read.work().pages_read, 1);
    assert_eq!(ready(read.lookup(&extra.name)), Ok(None));
    assert_eq!(read.work().pages_read, 1 + 4);
    assert!(matches!(
        ready(read.edit("", Edit::Insert(extra.clone()))),
        Err(ReadError::InvalidPath(
            ObjectError::MalformedEncoding { .. }
        ))
    ));
    drop(read);

    let leaf = Cid::from_text(
        manifest["pages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["id"] == "terminal-leaf")
            .unwrap()["cid"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    store.remove(&leaf).unwrap();
    for name in [&extra.name, &entries[0].name] {
        assert!(matches!(ready(reader(&root, &store).lookup(name)),
            Err(ReadError::Fetch { cid, .. }) if cid == leaf));
    }

    let base = fresh(&entries[..32]);
    let expanded = edited(&base, Edit::Insert(entries[32].clone()));
    assert_eq!(expanded.1.len(), 4);
    assert_eq!(expanded, fresh(&entries[..33]));
    assert_eq!(
        edited(&expanded, Edit::Remove(entries[32].name.clone())),
        base
    );
    let mut moved = entries[..33].to_vec();
    moved[0].name = "A".into();
    let rename = |from: &str, to: &str| Edit::Rename {
        from: from.into(),
        to: to.into(),
    };
    let across = edited(&expanded, rename(&entries[0].name, "A"));
    assert_eq!(across, fresh(&moved));
    assert_eq!(edited(&across, rename("A", &entries[0].name)), expanded);
    assert!(
        ready(
            reader(&across.0, &across.1)
                .edit("", rename("A", &entries[1].name.to_ascii_uppercase()))
        )
        .is_err()
    );
}

#[test]
fn cursors_never_mix_editions_or_expose_a_partial_sort() {
    let rows: Vec<_> = (0..257)
        .map(|i| DirectoryEntry {
            name: format!("item-{i:06}"),
            child: ObjectRef::public(Cid::from_draft_sha256(&[(i % 7) as u8])),
            kind: EntryKind::File,
        })
        .collect();
    let (old, mut store) = fresh(&rows);
    let mut revised = rows.clone();
    revised[56].child = ObjectRef::public(Cid::from_draft_sha256(b"new"));
    let (new, later) = fresh(&revised);
    for i in [56, 90] {
        assert_eq!(
            ready(reader(&old, &store).lookup(&rows[i].name)),
            Ok(Some(rows[i].clone()))
        );
    }
    let switched = Cell::new(false);
    let mut read = Reader::new(Layout::Prefix, old.clone(), DRAFT, async |cid| {
        let source = if switched.get() { &later } else { &store };
        source.get(cid).cloned().ok_or("unavailable")
    })
    .unwrap();
    let mut cursor = ready(read.list("")).unwrap();
    for chunk in rows.chunks(PAGE_SIZE) {
        assert_eq!(ready(cursor.next()).unwrap(), Some(chunk));
        switched.set(true);
    }
    assert_eq!(ready(cursor.next()).unwrap(), None);
    drop(cursor);
    assert_eq!(read.work().sort_entries, rows.len());
    assert_eq!(read.work().pages_read, store.len());
    drop(read);
    assert_eq!(
        ready(reader(&new, &later).lookup(&rows[56].name)),
        Ok(Some(revised[56].clone()))
    );

    // Substitute only the revised bucket, not the root. Even a miss on
    // that route needs a CID-verified page from the selected snapshot.
    let changed = store
        .keys()
        .find(|c| *c != old.cid() && !later.contains_key(*c))
        .unwrap()
        .clone();
    let replacement = later
        .iter()
        .find(|(c, _)| *c != new.cid() && !store.contains_key(*c))
        .unwrap()
        .1;
    store.insert(changed.clone(), replacement.clone());
    let mut read = reader(&old, &store);
    assert!(matches!(
        ready(read.lookup("moved")),
        Err(ReadError::Entity {
            cid,
            source: EntityError::Object(ObjectError::CidMismatch { .. })
        }) if cid == changed
    ));
    let mut cursor = ready(read.list("")).unwrap();
    for _ in 0..2 {
        assert!(
            matches!(ready(cursor.next()), Err(ReadError::Entity { cid, .. }) if cid == changed)
        );
    }
    drop(cursor);
    assert!(matches!(
        ready(read.edit("", Edit::Remove(rows[0].name.clone()))),
        Err(ReadError::Entity { cid, .. }) if cid == changed
    ));
}
