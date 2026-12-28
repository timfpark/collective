//! Offline public history vectors and local retention examples.

use alloc::collections::BTreeMap;

use super::*;
use crate::candidate::history::{COMMIT, History, INDEX, LIMITS};
use crate::{CommitParentRef, HistoryFormat};

const HISTORY: &str = "candidate-public-history-v1";
const OUTPUT: usize = BOUNDS.max_decompressed_bytes;

fn file(name: &str) -> Vec<u8> {
    fs::read(vector_path(HISTORY).join(name)).expect(name)
}

fn manifest() -> Value {
    serde_json::from_slice(&file("manifest.json")).unwrap()
}

fn public(value: &Value) -> ObjectRef {
    ObjectRef::public(text_cid(value.as_str().unwrap()).unwrap())
}

fn check_history(row: &Value, raw: &[u8]) -> Result<(), Failure> {
    let id = row["id"].as_str().unwrap();
    let role = match row["kind"].as_str().unwrap() {
        "object" => return check_object(row, raw),
        "commit" => COMMIT,
        "history-index" => INDEX,
        other => panic!("unknown history role {other}"),
    };
    let (reference, limit) = check_host(row, raw).inspect_err(|failure| {
        let reader = History::read(&public(&row["cid"]), raw, OUTPUT, role);
        assert_eq!(
            reader.err().as_ref(),
            Some(failure),
            "{id}: host and reader"
        );
    })?;
    if let Some(fields) = row.get("fields_hex") {
        let entity = decode(&reference, raw, limit).expect(id);
        assert!(
            entity.fields == chunks(fields).concat(),
            "{id}: field bytes"
        );
    }
    let decoded = History::read(&reference, raw, limit, role)?;
    assert!(
        row.get("expected_error").is_none(),
        "{id}: unexpectedly accepted"
    );

    let message;
    let logical = if role == COMMIT {
        assert_eq!(row.get("committed_at"), Some(&Value::Null));
        assert_eq!(row.get("author"), Some(&Value::Null));
        let repeats = row.get("repeat").map_or(1, |n| n.as_u64().unwrap());
        message = row["message"]
            .as_str()
            .unwrap()
            .repeat(usize::try_from(repeats).unwrap());
        History::Commit {
            data_root: public(&row["data_root"]),
            parents: cids(&row["parents"])
                .into_iter()
                .map(CommitParentRef::bare)
                .collect(),
            message: &message,
        }
    } else {
        History::Index {
            entries: cids(&row["entries"])
                .into_iter()
                .map(ObjectRef::public)
                .collect(),
            prev_index: match row.get("prev_index").unwrap() {
                Value::Null => None,
                cid => Some(public(cid)),
            },
        }
    };
    assert!(logical == decoded, "{id}: fields differ");
    for value in [logical, decoded] {
        let (cid, encoded) = value.write().expect(id);
        assert!(encoded == raw, "{id}: non-identical encoding");
        assert_eq!(&cid, reference.cid(), "{id}");
    }
    Ok(())
}

#[test]
fn candidate_public_history_v1_vectors() {
    let manifest = manifest();
    assert_eq!(manifest["format"], HISTORY);
    assert_eq!(manifest["status"], "candidate-only");
    assert_eq!(manifest["bindings"], "bindings.json");
    assert_eq!(manifest["table_version"], 1);
    assert_eq!(
        manifest["bounds"],
        json!({
            "max_parents": LIMITS.max_commit_parents,
            "max_message_bytes": LIMITS.max_commit_message_bytes,
            "max_entries": LIMITS.max_history_index_entries,
        })
    );
    let table: Value = serde_json::from_slice(&file("bindings.json")).unwrap();
    assert_eq!(
        table,
        json!({
            "table_version": manifest["table_version"],
            "status": "test-only",
            "object_bindings": format!("../{SUITE}/bindings.json"),
            "namespace_uuid": format!("{:032x}", u128::from_be_bytes(COMMIT.namespace_uuid)),
            "schemas": {"commit": identity(COMMIT), "history-index": identity(INDEX)}
        })
    );
    check_suite(HISTORY, &manifest, check_history);
}

#[test]
fn an_edit_and_a_fresh_import_share_directory_bytes_not_commit_ids() {
    let text = |s| ObjectRef::public(Example::Text(s).write().unwrap().0);
    let old = file("valid/directory-1890.bin");
    let root = ObjectRef::public(hash_object(&old).unwrap());
    let mut edited = Example::read(&root, &old, OUTPUT).unwrap();
    let Example::Branch { children, .. } = &mut edited else {
        panic!()
    };
    assert_eq!(children, &[text("year.txt"), text("1890")]);
    children[1] = text("1891");
    let imported = Example::Branch {
        mention: hash_object(&fixture("valid/leaf.bin")).unwrap(),
        children: vec![text("year.txt"), text("1891")],
    };
    let (root, raw) = imported.write().unwrap();
    assert_eq!(raw, file("valid/directory-1891.bin"));
    assert_eq!(edited.write().unwrap(), (root.clone(), raw));

    let save = |parents, message| {
        History::Commit {
            data_root: ObjectRef::public(root.clone()),
            parents,
            message,
        }
        .write()
        .unwrap()
    };
    let parent = CommitParentRef::bare(hash_object(&file("valid/first.bin")).unwrap());
    let (direct, bytes) = save(vec![], "Page 7: 1891");
    assert_eq!(bytes, file("valid/import.bin"));
    let (corrected, bytes) = save(vec![parent.clone()], "Page 7: 1891");
    assert_eq!(bytes, file("valid/correction.bin"));
    let (renoted, bytes) = save(vec![parent], "Corrig\u{e9}\n");
    assert_eq!(bytes, file("valid/different-note.bin"));
    assert_ne!(direct, corrected);
    assert_ne!(corrected, renoted);
}

#[test]
fn blind_retention_and_bounded_parent_walks_are_independent() {
    let manifest = manifest();
    let mut names = BTreeMap::new();
    let mut objects = BTreeMap::new();
    for group in ["valid", "boundary"] {
        for row in manifest[group].as_array().unwrap() {
            let cid = text_cid(row["cid"].as_str().unwrap()).unwrap();
            names.insert(row["id"].as_str().unwrap(), cid.clone());
            objects.insert(cid, file(row["file"].as_str().unwrap()));
        }
    }

    for case in manifest["walks"].as_array().unwrap() {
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
                pending.extend(verify_envelope(&cid, &objects[&cid]).unwrap().links);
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
            let History::Commit {
                data_root, parents, ..
            } = History::read(&ObjectRef::public(tip.clone()), raw, OUTPUT, COMMIT).unwrap()
            else {
                panic!()
            };
            assert!(retained.contains(data_root.cid()));
            assert!(matches!(
                Example::read(&data_root, &objects[data_root.cid()], OUTPUT),
                Ok(Example::Branch { .. })
            ));
            visited.push(tip);
            match parents.as_slice() {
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
fn draft_histories_and_candidates_require_separate_readers() {
    for (role, candidate, old, new) in [
        (
            COMMIT,
            "valid/correction.bin",
            "draft-commit-v0/valid/commit-genesis-public-object.bin",
            "draft-namespaced-commit-v0/valid/genesis.bin",
        ),
        (
            INDEX,
            "valid/page.bin",
            "draft-commit-v0/valid/history-index-rolling-window-object.bin",
            "draft-namespaced-history-index-v0/valid/rolling-mixed.bin",
        ),
    ] {
        let read_draft = |reader: HistoryFormat, cid: &Cid, raw: &[u8], policy| {
            let bounds = &ObjectBounds::DRAFT_DEFAULT;
            if role == COMMIT {
                reader
                    .decode_commit_object(cid, raw, None, bounds, &LIMITS, policy)
                    .map(|(_, value)| value.format())
            } else {
                reader
                    .decode_history_index_object(cid, raw, bounds, &LIMITS, policy)
                    .map(|(_, value)| value.format())
            }
        };
        let raw = file(candidate);
        let cid = hash_object(&raw).unwrap();
        assert!(
            Example::read(&ObjectRef::public(cid.clone()), &raw, OUTPUT)
                == Err(Failure(6, role.unsupported(&cid).into()))
        );
        for (layout, path) in [
            (HistoryFormat::Legacy, old),
            (HistoryFormat::NamespacedV1, new),
        ] {
            for policy in [FormatPolicy::AllowDraft, FormatPolicy::DurableOnly] {
                assert_eq!(
                    read_draft(layout, &cid, &raw, policy),
                    Err(ObjectError::UnsupportedCidVersion { version: CID })
                );
            }
            let draft = fs::read(vector_path(path)).unwrap();
            let old_cid = Cid::from_draft_sha256(&draft);
            assert_eq!(
                read_draft(
                    HistoryFormat::NamespacedV1,
                    &old_cid,
                    &draft,
                    FormatPolicy::AllowDraft
                ),
                Ok(layout)
            );
            assert!(matches!(
                History::read(&ObjectRef::public(old_cid), &draft, OUTPUT, role),
                Err(Failure(1, Error::DraftNotAllowed(0x81)))
            ));
        }
    }
}

#[test]
fn writer_rejects_keys_drafts_and_invalid_lists_before_emitting_bytes() {
    let root = hash_object(&file("valid/directory-1891.bin")).unwrap();
    let first = hash_object(&file("valid/first.bin")).unwrap();
    let key = ObjectKey::from_array([0; 32]);
    let keyed = ObjectRef::keyed(root.clone(), key.clone());
    let data = ObjectRef::public(root.clone());
    let entry = ObjectRef::public(first.clone());
    let parent = CommitParentRef::bare(first.clone());
    let commit = |data_root, parents| History::Commit {
        data_root,
        parents,
        message: "",
    };
    let page = |entries, prev_index| History::Index {
        entries,
        prev_index,
    };
    for value in [
        commit(keyed.clone(), vec![]),
        commit(data.clone(), vec![CommitParentRef::keyed(first, key)]),
        page(vec![keyed.clone()], None),
        page(vec![entry.clone()], Some(keyed)),
    ] {
        assert_eq!(value.write(), Err(Error::Wire(ObjectError::KeyInPlaintext)));
    }
    let draft = Cid::from_draft_sha256(b"draft");
    for value in [
        commit(data.clone(), vec![CommitParentRef::bare(draft.clone())]),
        page(vec![entry.clone()], Some(ObjectRef::public(draft))),
    ] {
        assert_eq!(value.write(), Err(Error::DraftNotAllowed(0x81)));
    }
    for value in [
        commit(data.clone(), vec![CommitParentRef::bare(root)]),
        commit(data.clone(), vec![parent.clone(), parent.clone()]),
        page(vec![], None),
        page(vec![entry.clone()], Some(entry.clone())),
        page(vec![entry.clone(), entry.clone()], None),
    ] {
        assert!(matches!(
            value.write(),
            Err(Error::Wire(ObjectError::MalformedEncoding { .. }))
        ));
    }
    let long = "\u{e9}".repeat(2048) + "x";
    for (value, expected) in [
        (
            commit(data.clone(), vec![parent; 17]),
            BoundKind::CommitParents,
        ),
        (
            History::Commit {
                data_root: data,
                parents: vec![],
                message: &long,
            },
            BoundKind::CommitMessageBytes,
        ),
        (
            page(vec![entry; 1025], None),
            BoundKind::HistoryIndexEntries,
        ),
    ] {
        assert!(
            matches!(value.write(), Err(Error::Wire(ObjectError::BoundsExceeded {kind, ..})) if kind == expected)
        );
    }
}
