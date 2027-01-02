//! Directory conformance and single-component lookup (ADR 0018).

mod support;

use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind, validate_name};
use collective_fs::draft::{EncodeEntity, encode_entity};
use collective_fs::{EntityError, RequiredRefs};
use collective_object::{
    Cid, CompressionCodec, EncodedObject, FormatPolicy, ObjectError, ObjectKey, ObjectRef,
    WriteEncryption, verify_and_decode_envelope,
};
use support::{BOUNDS, DRAFT, assert_step_six_error, hex, read_vector, vectors};

#[test]
fn exact_directory_vectors_and_reversed_writer_input() {
    let (dir, manifest) = vectors("draft-directory-v0");
    let key = ObjectKey::from_array([0; 32]);
    for group in ["valid", "boundary", "malformed", "unsupported"] {
        let rows = manifest[group].as_array().unwrap();
        assert!(!rows.is_empty());
        for row in rows {
            let id = row["id"].as_str().unwrap();
            let (reference, raw, encryption) = read_vector(&dir, row, &key);
            assert!(
                matches!(
                    Directory::decode(&reference, &raw, FormatPolicy::DurableOnly),
                    Err(EntityError::Object(
                        ObjectError::UnsupportedCidVersion { .. }
                    ))
                ),
                "{id}"
            );
            let result = Directory::decode(&reference, &raw, DRAFT);
            if matches!(group, "malformed" | "unsupported") {
                assert_step_six_error(row, result.expect_err(id));
                continue;
            }

            let directory = result.expect(id);
            let schema = directory.schema();
            assert_eq!(row["namespace_uuid"], hex(&schema.namespace_uuid), "{id}");
            assert_eq!(row["entity_type"], schema.entity_type, "{id}");
            assert_eq!(row["schema_version"], schema.schema_version, "{id}");
            let expected = row["entries"].as_array().unwrap();
            assert_eq!(directory.entries().len(), expected.len(), "{id}");
            for (entry, expected) in directory.entries().iter().zip(expected) {
                let kind = match entry.kind {
                    EntryKind::File => "file",
                    EntryKind::Directory => "directory",
                };
                assert_eq!(expected["name"], entry.name, "{id}");
                assert_eq!(expected["kind"], kind, "{id}");
                assert_eq!(expected["cid"], entry.child.cid().to_text(), "{id}");
                assert_eq!(expected["keyed"], entry.child.is_keyed(), "{id}");
                assert_eq!(directory.lookup(&entry.name), Ok(Some(entry)), "{id}");
            }

            let reversed =
                Directory::new(directory.entries().iter().rev().cloned().collect()).expect(id);
            let encoded =
                encode_entity(&reversed, CompressionCodec::NONE, encryption, DRAFT).expect(id);
            assert_eq!(encoded.raw_bytes(), raw, "{id}");
            assert_eq!(encoded.cid(), reference.cid(), "{id}");
        }
    }
}

fn entry(name: &str, kind: EntryKind, child: &ObjectRef) -> DirectoryEntry {
    DirectoryEntry {
        name: name.to_owned(),
        kind,
        child: child.clone(),
    }
}

fn public(entries: Vec<DirectoryEntry>) -> EncodedObject {
    encode_entity(
        &Directory::new(entries).unwrap(),
        CompressionCodec::NONE,
        WriteEncryption::None,
        DRAFT,
    )
    .unwrap()
}

#[test]
fn permutations_keep_name_order_and_multiplicity_separate_from_visible_links() {
    let empty = public(vec![]);
    let child = empty.public_ref();
    let file = ObjectRef::public(Cid::from_draft_sha512(b"unavailable file"));
    let first = entry("Z", EntryKind::File, &file);
    let alias = entry("Z-old", EntryKind::File, &file);
    let nested = entry("a", EntryKind::Directory, &child);
    let root = public(vec![nested.clone(), first.clone(), alias.clone()]);
    let other = public(vec![alias.clone(), nested.clone(), first.clone()]);
    assert_eq!(root.raw_bytes(), other.raw_bytes());
    assert_eq!(root.cid(), other.cid());

    let envelope =
        verify_and_decode_envelope(root.cid(), root.raw_bytes(), &BOUNDS, DRAFT).unwrap();
    assert_eq!(envelope.links(), &[empty.cid().clone(), file.cid().clone()]);
    let directory = Directory::decode(&root.public_ref(), root.raw_bytes(), DRAFT).unwrap();
    assert_eq!(directory.entries(), &[first, alias, nested]);
    assert!(directory.required_refs().eq([&file, &file, &child]));
    assert_eq!(directory.lookup("z"), Ok(None));
    assert_eq!(directory.lookup("Z").unwrap().unwrap().child, file);

    let found = directory.lookup("a").unwrap().unwrap();
    let subdir = Directory::decode(&found.child, empty.raw_bytes(), DRAFT).unwrap();
    assert!(subdir.entries().is_empty());
    assert_eq!(subdir.lookup("Z"), Ok(None));
}

#[test]
fn invalid_components_are_neither_writable_nor_lookup_misses() {
    let empty = Directory::new(vec![]).unwrap();
    let child = ObjectRef::public(Cid::from_draft_sha256(b"child"));
    for name in [
        "",
        ".",
        "..",
        "x.",
        "/x",
        "x/y",
        "x\\y",
        "C:x",
        "x\0",
        "x\n",
        "x y",
        "%2e",
        "\u{e9}",
        "CON",
        "pRn.log",
        "aUX.old.txt",
        "nul",
        &"n".repeat(256),
    ] {
        assert!(empty.lookup(name).is_err(), "{name:?}");
        assert!(
            Directory::new(vec![entry(name, EntryKind::File, &child)]).is_err(),
            "{name:?}"
        );
    }
    for n in 0..=9 {
        assert!(validate_name(&format!("cOm{n}.txt")).is_err());
        assert!(validate_name(&format!("LpT{n}")).is_err());
    }
    for name in [
        ".hidden",
        "a..b",
        "_X-9",
        "com10",
        "lpt",
        "conifer",
        &"n".repeat(255),
    ] {
        assert_eq!(empty.lookup(name), Ok(None), "{name:?}");
    }
}

#[test]
fn writers_reject_collisions_excess_aliases_and_inconsistent_children() {
    let child = ObjectRef::public(Cid::from_draft_sha256(b"child"));
    let keyed = ObjectRef::keyed(child.cid().clone(), ObjectKey::from_array([0; 32]));
    let file = |name: &str| entry(name, EntryKind::File, &child);
    for entries in [
        vec![file("a"), file("a")],
        vec![file("A"), file("B"), file("a")],
        vec![file("a"), entry("b", EntryKind::Directory, &child)],
        vec![file("a"), entry("b", EntryKind::File, &keyed)],
        (0..257).map(|i| file(&i.to_string())).collect(),
    ] {
        assert!(matches!(
            Directory::new(entries),
            Err(ObjectError::MalformedEncoding { .. })
        ));
    }
    let private = Directory::new(vec![entry("a", EntryKind::File, &keyed)]).unwrap();
    assert_eq!(
        encode_entity(
            &private,
            CompressionCodec::NONE,
            WriteEncryption::None,
            DRAFT
        ),
        Err(ObjectError::KeyInPlaintext)
    );
}

#[test]
fn directories_preserve_policy_integrity_and_key_checks_before_lookup() {
    let object = public(vec![]);
    let raw = object.raw_bytes();
    let reference = object.public_ref();
    let empty = Directory::new(vec![]).unwrap();
    assert!(matches!(
        encode_entity(
            &empty,
            CompressionCodec::NONE,
            WriteEncryption::None,
            FormatPolicy::DurableOnly
        ),
        Err(ObjectError::UnsupportedCidVersion { .. })
    ));
    assert!(matches!(
        Directory::decode(&reference, &[0], DRAFT),
        Err(EntityError::Object(ObjectError::CidMismatch { .. }))
    ));
    let keyed = ObjectRef::keyed(object.cid().clone(), ObjectKey::from_array([0; 32]));
    assert_eq!(
        Directory::decode(&keyed, raw, DRAFT),
        Err(EntityError::Object(ObjectError::ReferenceCodecMismatch))
    );
}
