//! Public commits, archive pages and bounded local walks over verified bytes.

use std::collections::BTreeMap;

use super::example::Example;
use super::*;
use collective_object::{
    Commit, CommitAuthor, CommitBounds, CommitParentRef, HistoryIndex, PUBLIC_COMMIT_V1,
    PUBLIC_HISTORY_INDEX_V1, decode_commit_object_for_ref, decode_history_index_object,
    encode_commit_object, encode_history_index_object,
};

const HISTORY: &str = "public-history-v1";
const LIMITS: CommitBounds = CommitBounds::PUBLIC_V1;

fn file(name: &str) -> Vec<u8> {
    fs::read(vector_path(HISTORY).join(name)).expect(name)
}

fn write_commit(commit: &Commit) -> Result<EncodedObject, ObjectError> {
    encode_commit_object(
        commit,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &BOUNDS,
        &LIMITS,
        POLICY,
    )
}

fn write_index(index: &HistoryIndex) -> Result<EncodedObject, ObjectError> {
    encode_history_index_object(index, CompressionCodec::NONE, &BOUNDS, &LIMITS, POLICY)
}

fn check_value<T: Eq + std::fmt::Debug>(
    row: &Value,
    raw: &[u8],
    generic: Result<DecodedObject, Failure>,
    typed: Result<(DecodedObject, T), ObjectError>,
    logical: impl FnOnce() -> T,
    write: impl Fn(&T) -> Result<EncodedObject, ObjectError>,
) -> Result<(), Failure> {
    let id = row["id"].as_str().unwrap();
    let generic = generic.inspect_err(|failure| {
        assert_eq!(
            typed.as_ref().unwrap_err(),
            &failure.1,
            "{id}: first failure"
        );
    })?;
    let (decoded, value) = typed.map_err(|err| Failure(6, err))?;
    assert_eq!(generic, decoded, "{id}");
    let logical = logical();
    assert_eq!(logical, value, "{id}");
    for entity in [logical, value] {
        let encoded = write(&entity).expect(id);
        assert!(encoded.raw_bytes() == raw, "{id}: non-identical encoding");
        assert_eq!(encoded.cid(), &text_cid(&row["cid"]), "{id}");
    }
    Ok(())
}

pub(super) fn check(
    row: &Value,
    raw: &[u8],
    reference: &ObjectRef,
    generic: Result<DecodedObject, Failure>,
) -> Result<(), Failure> {
    if row["kind"] == "commit" {
        check_value(
            row,
            raw,
            generic,
            decode_commit_object_for_ref(reference, raw, &BOUNDS, &LIMITS, POLICY),
            || {
                assert_eq!(row.get("committed_at"), Some(&Value::Null));
                assert_eq!(row.get("author"), Some(&Value::Null));
                let n = usize::try_from(row["repeat"].as_u64().unwrap_or(1)).unwrap();
                Commit::new(
                    ObjectRef::public(text_cid(&row["data_root"])),
                    cids(&row["parents"])
                        .into_iter()
                        .map(CommitParentRef::bare)
                        .collect(),
                    None,
                    row["message"].as_str().unwrap().repeat(n),
                    None,
                    &LIMITS,
                )
                .unwrap()
            },
            write_commit,
        )
    } else {
        check_value(
            row,
            raw,
            generic,
            decode_history_index_object(reference.cid(), raw, &BOUNDS, &LIMITS, POLICY),
            || {
                let prev = match row.get("prev_index").unwrap() {
                    Value::Null => None,
                    cid => Some(text_cid(cid)),
                };
                HistoryIndex::new(cids(&row["entries"]), prev, &LIMITS).unwrap()
            },
            write_index,
        )
    }
}

#[test]
fn public_history_v1_vectors_and_walks() {
    assert_eq!(
        table(HISTORY),
        json!({
            "table_version": 1,
            "status": "frozen",
            "object_bindings": format!("../{SUITE}/bindings.json"),
            "namespace_uuid": format!("{:032x}", u128::from_be_bytes(PUBLIC_COMMIT_V1.namespace_uuid)),
            "schemas": {"commit": identity(PUBLIC_COMMIT_V1), "history-index": identity(PUBLIC_HISTORY_INDEX_V1)}
        })
    );
    let manifest = check_suite(
        HISTORY,
        json!({
            "max_parents": LIMITS.max_commit_parents,
            "max_message_bytes": LIMITS.max_commit_message_bytes,
            "max_entries": LIMITS.max_history_index_entries,
        }),
    );
    let mut names = BTreeMap::new();
    let mut objects = BTreeMap::new();
    for group in ["valid", "boundary"] {
        for row in manifest[group].as_array().unwrap() {
            let cid = text_cid(&row["cid"]);
            names.insert(row["id"].as_str().unwrap(), cid.clone());
            objects.insert(cid, file(row["file"].as_str().unwrap()));
        }
    }
    let walks = manifest["walks"].as_array().unwrap();
    assert!(!walks.is_empty());
    for case in walks {
        let id = &case["id"];
        let resolve = |field: &str| {
            case[field]
                .as_array()
                .unwrap()
                .iter()
                .map(|name| names[name.as_str().unwrap()].clone())
                .collect::<Vec<_>>()
        };
        let mut retained = BTreeSet::new();
        let mut pending = resolve("roots");
        while let Some(cid) = pending.pop() {
            if retained.insert(cid.clone()) {
                let envelope =
                    verify_and_decode_envelope(&cid, &objects[&cid], &BOUNDS, POLICY).unwrap();
                pending.extend_from_slice(envelope.links());
            }
        }
        assert_eq!(retained, BTreeSet::from_iter(resolve("retained")), "{id}");

        let mut tip = names[case["tip"].as_str().unwrap()].clone();
        let max_objects = case["max_objects"].as_u64().unwrap();
        let mut left = case["max_bytes"].as_u64().unwrap();
        let mut visited = Vec::new();
        let end = loop {
            if !retained.contains(&tip) {
                assert_eq!(case["missing"], tip.to_text(), "{id}");
                break "gap";
            }
            let raw = &objects[&tip];
            if visited.len() as u64 == max_objects
                || visited.contains(&tip)
                || raw.len() as u64 > left
            {
                break "incomplete";
            }
            left -= raw.len() as u64;
            let (_, commit) = decode_commit_object_for_ref(
                &ObjectRef::public(tip.clone()),
                raw,
                &BOUNDS,
                &LIMITS,
                POLICY,
            )
            .unwrap();
            let root = commit.data_root();
            assert!(retained.contains(root.cid()));
            let directory =
                decode_object_for_ref(root, &objects[root.cid()], &BOUNDS, POLICY).unwrap();
            assert!(matches!(
                Example::read(root.cid(), &directory),
                Ok(Example::Branch { .. })
            ));
            visited.push(tip);
            match commit.parents() {
                [] => break "first",
                [parent] => tip = parent.cid().clone(),
                _ => panic!("{id}: not a single-author fixture"),
            }
        };
        assert_eq!(visited, resolve("visited"), "{id}");
        assert_eq!(case["end"], end, "{id}");
    }
}

#[test]
fn an_edit_and_a_fresh_import_share_directory_bytes_not_commit_ids() {
    let text = |s| Example::Text(s).write().unwrap().public_ref();
    let old = file("valid/directory-1890.bin");
    let root = ObjectRef::public(hash_object(&old));
    let decoded = decode_object_for_ref(&root, &old, &BOUNDS, POLICY).unwrap();
    let mut edited = Example::read(root.cid(), &decoded).unwrap();
    let Example::Branch { children, .. } = &mut edited else {
        panic!()
    };
    assert_eq!(children, &[text("year.txt"), text("1890")]);
    children[1] = text("1891");
    let imported = Example::Branch {
        mention: hash_object(&fixture("valid/leaf.bin")),
        children: vec![text("year.txt"), text("1891")],
    }
    .write()
    .unwrap();
    assert_eq!(imported.raw_bytes(), file("valid/directory-1891.bin"));
    assert_eq!(edited.write().unwrap(), imported);
    let save = |parents, message: &str| {
        let commit =
            Commit::new(imported.public_ref(), parents, None, message, None, &LIMITS).unwrap();
        write_commit(&commit).unwrap()
    };
    let parent = CommitParentRef::bare(hash_object(&file("valid/first.bin")));
    let direct = save(vec![], "Page 7: 1891");
    let corrected = save(vec![parent.clone()], "Page 7: 1891");
    let renoted = save(vec![parent], "Corrig\u{e9}\n");
    assert_eq!(direct.raw_bytes(), file("valid/import.bin"));
    assert_eq!(corrected.raw_bytes(), file("valid/correction.bin"));
    assert_eq!(renoted.raw_bytes(), file("valid/different-note.bin"));
    assert_ne!(direct.cid(), corrected.cid());
    assert_ne!(corrected.cid(), renoted.cid());
}

#[test]
fn public_history_writers_do_not_drop_draft_metadata_or_carry_capabilities() {
    let root = hash_object(&file("valid/directory-1891.bin"));
    let first = hash_object(&file("valid/first.bin"));
    let key = ObjectKey::from_array([0; 32]);
    let data = ObjectRef::public(root.clone());
    let commit = |root, parents, time, author| {
        Commit::new(
            root,
            parents,
            time,
            "",
            author,
            &CommitBounds::DRAFT_DEFAULT,
        )
        .unwrap()
    };
    for value in [
        commit(ObjectRef::keyed(root, key.clone()), vec![], None, None),
        commit(
            data.clone(),
            vec![CommitParentRef::keyed(first.clone(), key)],
            None,
            None,
        ),
    ] {
        assert_eq!(write_commit(&value), Err(ObjectError::KeyInPlaintext));
    }
    for value in [
        commit(data.clone(), vec![], Some(0), None),
        commit(
            data.clone(),
            vec![],
            None,
            Some(CommitAuthor::advisory_label("Sam").unwrap()),
        ),
    ] {
        assert!(matches!(
            write_commit(&value),
            Err(ObjectError::MalformedEncoding { .. })
        ));
    }
    let draft = Cid::from_draft_sha256(b"draft");
    let parent = CommitParentRef::bare(draft.clone());
    assert!(write_commit(&commit(data, vec![parent], None, None)).is_err());
    assert!(write_index(&HistoryIndex::paged(vec![first], draft, &LIMITS).unwrap()).is_err());
}

#[test]
fn history_requires_the_exact_schema_and_profile() {
    let raw = file("valid/correction.bin");
    let reference = ObjectRef::public(hash_object(&raw));
    let decoded = decode_object_for_ref(&reference, &raw, &BOUNDS, POLICY).unwrap();
    assert!(
        Example::read(reference.cid(), &decoded)
            == Err(PUBLIC_COMMIT_V1.unsupported(reference.cid()))
    );
    assert!(
        decode_commit_object_for_ref(&reference, &raw, &BOUNDS, &LIMITS, FormatPolicy::AllowDraft)
            .is_err()
    );
    let raw = file("valid/page.bin");
    assert!(
        decode_history_index_object(
            &hash_object(&raw),
            &raw,
            &BOUNDS,
            &LIMITS,
            FormatPolicy::AllowDraft
        )
        .is_err()
    );
}

#[test]
fn larger_caller_budgets_cannot_change_the_public_history_format() {
    let relaxed = CommitBounds {
        max_commit_message_bytes: 8192,
        max_history_index_entries: 2048,
        ..LIMITS
    };
    let root = ObjectRef::public(hash_object(&file("valid/directory-1891.bin")));
    let commit = Commit::genesis(root, None, "x".repeat(4097), None, &relaxed).unwrap();
    assert!(matches!(
        encode_commit_object(
            &commit,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &BOUNDS,
            &relaxed,
            POLICY
        ),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::CommitMessageBytes,
            limit: 4096,
            ..
        })
    ));
    let raw = file("malformed/too-many-entries.bin");
    assert!(matches!(
        decode_history_index_object(&hash_object(&raw), &raw, &BOUNDS, &relaxed, POLICY),
        Err(ObjectError::BoundsExceeded {
            kind: BoundKind::HistoryIndexEntries,
            limit: 1024,
            ..
        })
    ));
}
