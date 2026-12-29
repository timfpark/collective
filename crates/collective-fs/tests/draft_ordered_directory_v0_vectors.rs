//! Ordered proofs and exact bytes checked without a host or file bodies.

mod support;

use std::collections::BTreeMap;

use collective_fs::EntityError;
use collective_fs::draft::catalog::{Edit, Layout, PAGE_SIZE, Reader};
use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind};
use collective_fs::draft::reader::ReadError;
use collective_object::{Cid, EncodedObject, FormatPolicy, ObjectError, ObjectKey, ObjectRef};
use support::{DRAFT, assert_step_six_error, read_vector, ready, vectors};

type Store = BTreeMap<Cid, Vec<u8>>;
type Missing = &'static str;

fn reader(
    store: &Store,
    root: &ObjectRef,
) -> Reader<impl AsyncFnMut(&Cid) -> Result<Vec<u8>, Missing>> {
    Reader::new(Layout::Ordered, root.clone(), DRAFT, async |cid| {
        store.get(cid).cloned().ok_or("unavailable")
    })
    .unwrap()
}

async fn listing(
    store: &Store,
    root: &ObjectRef,
) -> Result<Vec<DirectoryEntry>, ReadError<Missing>> {
    let mut reader = reader(store, root);
    let mut cursor = reader.list("").await?;
    let mut entries = Vec::new();
    while let Some(window) = cursor.next().await? {
        assert!((1..=PAGE_SIZE).contains(&window.len()));
        entries.extend_from_slice(window);
    }
    Ok(entries)
}

#[test]
fn independent_vectors_check_exact_encoding_and_both_sides_of_page_edges() {
    let (dir, manifest) = vectors("draft-ordered-directory-v0");
    let key = ObjectKey::from_array([0; 32]);
    let mut store = Store::new();
    for group in ["valid", "boundary", "malformed", "unsupported"] {
        for row in manifest[group].as_array().unwrap() {
            let (reference, raw, _) = read_vector(&dir, row, &key);
            store.insert(reference.into_cid(), raw);
        }
    }
    for group in ["valid", "boundary", "malformed", "unsupported"] {
        for row in manifest[group].as_array().unwrap() {
            let id = row["id"].as_str().unwrap();
            let root = ObjectRef::public(Cid::from_text(row["cid"].as_str().unwrap()).unwrap());
            let result = ready(listing(&store, &root));
            if matches!(group, "malformed" | "unsupported") {
                let ReadError::Entity { source, .. } = result.expect_err(id) else {
                    panic!("{id}: not a writer error");
                };
                assert_step_six_error(row, source);
                if let Some(name) = row["proof"].as_str() {
                    assert!(
                        matches!(
                            ready(reader(&store, &root).lookup(name)),
                            Err(ReadError::Entity { .. })
                        ),
                        "{id}"
                    );
                }
                continue;
            }
            let mut entries = result.expect(id);
            assert_eq!(
                row["names"].as_array().unwrap().len(),
                entries.len(),
                "{id}"
            );
            for (i, entry) in entries.iter().enumerate() {
                assert_eq!(row["names"][i], entry.name, "{id}");
                assert_eq!(row["kind"] == "file", entry.kind == EntryKind::File, "{id}");
                assert_eq!(row["entry_cid"], entry.child.cid().to_text(), "{id}");
            }
            entries.reverse();
            let batch = Layout::Ordered.encode(entries, DRAFT).expect(id);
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
}

fn rows(n: usize) -> Vec<DirectoryEntry> {
    (0..n)
        .map(|i| DirectoryEntry {
            name: format!("N{i:04}"),
            kind: EntryKind::File,
            child: ObjectRef::public(Cid::from_draft_sha256(&[(i % 3) as u8])),
        })
        .collect()
}

#[test]
fn adaptive_uses_the_existing_bytes_and_rechecks_the_boundary_on_every_edit() {
    let entries = rows(257);
    for count in [0, 32, 33, 255, 256, 257] {
        let input = &entries[..count];
        let fixed = if count <= 256 {
            Layout::Flat
        } else {
            Layout::Ordered
        };
        assert_eq!(
            Layout::Adaptive
                .encode(input.iter().rev().cloned().collect(), DRAFT)
                .unwrap(),
            fixed.encode(input.to_vec(), DRAFT).unwrap()
        );
    }

    let mut store = Store::new();
    let mut save = |batch: Vec<EncodedObject>| {
        let root = batch.last().unwrap().public_ref();
        store.extend(batch.into_iter().map(|p| p.into_parts()));
        root
    };
    let full = save(
        Layout::Adaptive
            .encode(entries[..256].to_vec(), DRAFT)
            .unwrap(),
    );
    let wide = save(Layout::Adaptive.encode(entries.clone(), DRAFT).unwrap());
    let ordered = save(
        Layout::Ordered
            .encode(entries[..256].to_vec(), DRAFT)
            .unwrap(),
    );
    let open = |root| {
        Reader::new(Layout::Adaptive, root, DRAFT, async |cid| {
            store.get(cid).cloned().ok_or("unavailable")
        })
        .unwrap()
    };
    let mut small = open(full.clone());
    assert_eq!(ready(small.lookup("N0031a")), Ok(None));
    assert_eq!(small.work().pages_read, 1);
    let grown = ready(small.edit("", Edit::Insert(entries[256].clone()))).unwrap();
    assert_eq!(grown.last().unwrap().public_ref(), wide);
    let mut large = open(wide);
    assert_eq!(ready(large.lookup("N0255a")), Ok(None));
    assert_eq!(large.work().pages_read, 5);
    let shrunk = ready(large.edit("", Edit::Remove("N0256".into()))).unwrap();
    assert_eq!(shrunk.len(), 1);
    assert_eq!(shrunk[0].public_ref(), full);
    assert_eq!(
        ready(large.lookup("N0256")).unwrap(),
        Some(entries[256].clone())
    );
    assert!(ready(open(ordered.clone()).lookup("N0031a")).is_err());
    assert_eq!(ready(reader(&store, &ordered).lookup("N0031a")), Ok(None));
}

#[test]
fn adaptive_rejects_invalid_entries_and_never_reinterprets_a_bad_proof() {
    for count in [256, 257] {
        for name in ["aux.txt", "../a", "N0000", "n0000", &"x".repeat(256)] {
            let mut entries = rows(count);
            entries.last_mut().unwrap().name = name.into();
            assert!(Layout::Adaptive.encode(entries, DRAFT).is_err());
        }
        let mut entries = rows(count);
        entries.last_mut().unwrap().kind = EntryKind::Directory;
        assert!(Layout::Adaptive.encode(entries, DRAFT).is_err());
        let mut entries = rows(count);
        entries.last_mut().unwrap().child = ObjectRef::keyed(
            Cid::from_draft_sha256(b"private"),
            ObjectKey::from_array([0; 32]),
        );
        assert_eq!(
            Layout::Adaptive.encode(entries, DRAFT),
            Err(ObjectError::KeyInPlaintext)
        );
    }

    for (format, ids) in [
        (
            "draft-directory-v0",
            &["entry-overflow", "out-of-order", "link-mismatch"][..],
        ),
        (
            "draft-ordered-directory-v0",
            &["height-overflow", "fanout-overflow"][..],
        ),
    ] {
        let (dir, manifest) = vectors(format);
        let key = ObjectKey::from_array([0; 32]);
        for &id in ids {
            let row = manifest["malformed"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["id"] == id)
                .unwrap();
            let (root, raw, _) = read_vector(&dir, row, &key);
            let mut read = Reader::new(Layout::Adaptive, root.clone(), DRAFT, async |cid| {
                assert_eq!(cid, root.cid());
                Ok::<_, Missing>(raw.as_slice())
            })
            .unwrap();
            let ReadError::Entity { source, .. } = ready(read.lookup("missing")).expect_err(id)
            else {
                panic!("{id}: expected a writer error");
            };
            assert_step_six_error(row, source);
        }
    }
}

#[test]
fn multilevel_cursor_and_point_proofs_do_not_open_values_or_skip_gaps() {
    let entries = rows(257);
    let batch = Layout::Ordered.encode(entries.clone(), DRAFT).unwrap();
    let root = batch.last().unwrap().public_ref();
    let mut store: Store = batch
        .iter()
        .map(|o| (o.cid().clone(), o.raw_bytes().to_vec()))
        .collect();
    assert_eq!(ready(listing(&store, &root)).unwrap(), entries);
    for i in [0, 31, 32, 255, 256] {
        let mut read = reader(&store, &root);
        assert_eq!(
            ready(read.lookup(&entries[i].name)).unwrap().as_ref(),
            Some(&entries[i])
        );
        assert_eq!(read.work().pages_read, 3);
    }
    for name in ["A", "N0031a", "N0255-", "n0001", "z"] {
        assert_eq!(ready(reader(&store, &root).lookup(name)), Ok(None));
    }
    let mut read = reader(&store, &root);
    let mut cursor = ready(read.list("")).unwrap();
    assert_eq!(ready(cursor.next()).unwrap().unwrap(), &entries[..32]);
    drop(cursor);
    assert_eq!(read.work().pages_read, 3);
    drop(read);

    // The gap crosses index nodes: neither adjacent leaf can be omitted.
    for i in [7, 8] {
        let cid = batch[i].cid();
        let raw = store.remove(cid).unwrap();
        assert!(matches!(ready(reader(&store, &root).lookup("N0255-")),
            Err(ReadError::Fetch { cid: missing, .. }) if &missing == cid));
        assert!(matches!(
            ready(listing(&store, &root)),
            Err(ReadError::Fetch { .. })
        ));
        store.insert(cid.clone(), vec![0]);
        assert!(matches!(
            ready(reader(&store, &root).lookup("N0255-")),
            Err(ReadError::Entity {
                source: EntityError::Object(ObjectError::CidMismatch { .. }),
                ..
            })
        ));
        store.insert(cid.clone(), raw);
    }
}

#[test]
fn replacing_a_file_requires_an_existing_file_and_preserves_the_old_catalog() {
    let mut entries = rows(33);
    entries[32].kind = EntryKind::Directory;
    entries[32].child = ObjectRef::public(Cid::from_draft_sha256(b"subdirectory"));
    let batch = Layout::Ordered.encode(entries.clone(), DRAFT).unwrap();
    let root = batch.last().unwrap().public_ref();
    let store: Store = batch.into_iter().map(|o| o.into_parts()).collect();
    let child = ObjectRef::public(Cid::from_draft_sha256(b"replacement"));
    let replace = |name: &str| Edit::ReplaceFile {
        name: name.into(),
        child: child.clone(),
    };
    let mut read = reader(&store, &root);
    assert!(matches!(
        ready(read.edit("", replace("missing"))),
        Err(ReadError::NameAbsent { .. })
    ));
    assert!(matches!(
        ready(read.edit("", replace("N0032"))),
        Err(ReadError::WrongKind { .. })
    ));
    let changed = ready(read.edit("", replace("N0000"))).unwrap();
    assert_eq!(ready(listing(&store, &root)).unwrap(), entries);
    entries[0].child = child;
    let clean = Layout::Ordered.encode(entries, DRAFT).unwrap();
    assert_eq!(changed.last().unwrap().cid(), clean.last().unwrap().cid());
}

#[test]
fn invalid_requests_and_cross_page_conflicts_do_not_create_new_editions() {
    let mut entries = rows(65);
    let batch = Layout::Ordered.encode(entries.clone(), DRAFT).unwrap();
    let root = batch.last().unwrap().public_ref();
    let store: Store = batch.into_iter().map(|o| o.into_parts()).collect();
    let mut read = reader(&store, &root);
    assert!(matches!(
        ready(read.lookup("N0001/aux")),
        Err(ReadError::InvalidPath(_))
    ));
    assert_eq!(read.work().pages_read, 0);
    assert!(
        ready(read.edit(
            "",
            Edit::Rename {
                from: "N0064".into(),
                to: "n0001".into()
            }
        ))
        .is_err()
    );
    assert!(ready(read.edit("", Edit::Remove("absent".into()))).is_err());
    assert_eq!(ready(listing(&store, &root)).unwrap(), entries);
    entries[64].kind = EntryKind::Directory;
    assert!(Layout::Ordered.encode(entries, DRAFT).is_err());
    assert!(
        Layout::Ordered
            .encode(vec![], FormatPolicy::DurableOnly)
            .is_err()
    );
    assert!(
        Reader::new(
            Layout::Ordered,
            root.clone(),
            FormatPolicy::DurableOnly,
            async |_: &Cid| Ok::<_, Missing>(vec![0u8])
        )
        .is_err()
    );
}
