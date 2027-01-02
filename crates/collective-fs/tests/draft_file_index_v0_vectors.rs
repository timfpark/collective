//! Independent `file-index` bytes and the public grouping rules.

mod support;

use std::collections::BTreeMap;
use std::fs;

use collective_fs::EntityError;
use collective_fs::draft::file::{File, FilePart, MAX_DATA_BYTES};
use collective_fs::draft::file_index::{
    FileIndex, Grouping, IndexEntry, IndexNode, MAX_NODE_BYTES, SCHEMA,
};
use collective_object::{Cid, FormatPolicy, ObjectError, ObjectRef, verify_and_decode_envelope};
use support::{BOUNDS, DRAFT, assert_step_six_error, cids, hex, vectors};

#[test]
fn draft_file_index_v0_bytes_links_cuts_and_child_checks() {
    let (dir, manifest) = vectors("draft-file-index-v0");
    assert_eq!(manifest["namespace_uuid"], hex(&SCHEMA.namespace_uuid));
    assert_eq!(manifest["entity_type"], SCHEMA.entity_type);
    assert_eq!(manifest["schema_version"], SCHEMA.schema_version);
    let mut leaves = BTreeMap::<Cid, Vec<FilePart>>::new();
    for group in ["valid", "boundary", "malformed"] {
        let rows = manifest[group].as_array().unwrap();
        assert!(!rows.is_empty());
        for row in rows {
            let id = row["id"].as_str().unwrap();
            let raw = fs::read(dir.join(row["file"].as_str().unwrap())).unwrap();
            let cid = Cid::from_text(row["cid"].as_str().unwrap()).unwrap();
            let reference = ObjectRef::public(cid.clone());
            let envelope = verify_and_decode_envelope(&cid, &raw, &BOUNDS, DRAFT).expect(id);
            assert_eq!(envelope.links(), cids(&row["links"]), "{id}");
            let grouping = match row["grouping"].as_str().unwrap() {
                "fixed" => Grouping::Fixed,
                "anchored" => Grouping::Anchored,
                other => panic!("{id}: unknown policy {other}"),
            };
            assert!(matches!(
                IndexNode::decode_root(&reference, &raw, grouping, FormatPolicy::DurableOnly),
                Err(EntityError::Object(
                    ObjectError::UnsupportedCidVersion { .. }
                ))
            ));
            let result = IndexNode::decode_root(&reference, &raw, grouping, DRAFT);
            if group == "malformed" {
                let result = if let Some(index) = row["child_index"].as_u64() {
                    let child = fs::read(dir.join(row["child_file"].as_str().unwrap())).unwrap();
                    result
                        .expect(id)
                        .decode_child(index as usize, &child, DRAFT)
                } else {
                    result
                };
                assert_step_six_error(row, result.expect_err(id));
                continue;
            }

            let node = result.expect(id);
            assert_eq!(row["height"], node.height(), "{id}");
            assert_eq!(row["length"], node.byte_len(), "{id}");
            assert!(matches!(
                File::decode(&reference, &raw, DRAFT),
                Err(EntityError::UnsupportedSchema { .. })
            ));
            let mut children = Vec::new();
            let mut parts = Vec::new();
            for child in row["children"].as_array().unwrap() {
                let entry = IndexEntry {
                    child: ObjectRef::public(
                        Cid::from_text(child["cid"].as_str().unwrap()).unwrap(),
                    ),
                    length: child["length"].as_u64().unwrap(),
                    width: child["width"].as_u64().unwrap_or(0).try_into().unwrap(),
                };
                for _ in 0..child["repeat"].as_u64().unwrap_or(1) {
                    children.push(entry.clone());
                    if node.height() == 1 {
                        parts.push(FilePart {
                            child: entry.child.clone(),
                            length: entry.length,
                        });
                    } else {
                        parts.extend_from_slice(&leaves[entry.child.cid()]);
                    }
                }
            }
            assert_eq!(node.entries(), children, "{id}");
            let built = FileIndex::build(grouping, &parts, DRAFT).expect(id);
            assert_eq!(built.root(), &reference, "{id}");
            assert_eq!(
                built.nodes().find(|o| o.cid() == &cid).unwrap().raw_bytes(),
                raw,
                "{id}"
            );
            leaves.insert(cid, parts);
        }
    }
}

fn inventory(index: &FileIndex) -> BTreeMap<&Cid, &[u8]> {
    index.nodes().map(|o| (o.cid(), o.raw_bytes())).collect()
}

fn check(index: &FileIndex, grouping: Grouping, parts: &[FilePart]) -> u8 {
    let fresh = FileIndex::build(grouping, parts, DRAFT).unwrap();
    let map = inventory(index);
    assert_eq!(index.root(), fresh.root());
    assert_eq!(map, inventory(&fresh));
    assert!(map.values().all(|raw| raw.len() <= MAX_NODE_BYTES));
    let root =
        IndexNode::decode_root(index.root(), map[index.root().cid()], grouping, DRAFT).unwrap();
    assert_eq!(root.byte_len(), parts.iter().map(|p| p.length).sum::<u64>());
    root.height()
}

#[test]
fn insert_delete_and_undo_match_a_clean_build_across_height_changes() {
    let input: Vec<_> = (0..4097_u32)
        .map(|n| FilePart {
            length: u64::from(n + 1),
            child: ObjectRef::public(Cid::from_draft_sha256(&n.to_le_bytes())),
        })
        .collect();
    for grouping in [Grouping::Fixed, Grouping::Anchored] {
        for (count, height) in [(0, 1), (16, 1), (256, 2), (4096, 3)] {
            let mut parts = input[..count].to_vec();
            let old = FileIndex::build(grouping, &parts, DRAFT).unwrap();
            let before = check(&old, grouping, &parts);
            let added = old.splice(0..0, &input[count..=count], DRAFT).unwrap();
            parts.insert(0, input[count].clone());
            let after = check(&added, grouping, &parts);
            if grouping == Grouping::Fixed || count <= 16 {
                assert_eq!((before, after), (height, height + u8::from(count != 0)));
            }
            let restored = added.splice(0..1, &[], DRAFT).unwrap();
            assert_eq!(check(&restored, grouping, &input[..count]), before);
            assert_eq!(inventory(&restored), inventory(&old));
            if count > 16 && grouping == Grouping::Anchored {
                assert!(added.work().nodes_reused > 0);
                assert!(added.work().references_scanned > parts.len() as u64);
            }
        }
    }
}

#[test]
fn refusing_oversize_and_disagreeing_occurrences_does_not_change_the_old_tree() {
    let part = FilePart {
        length: MAX_DATA_BYTES as u64,
        child: ObjectRef::public(Cid::from_draft_sha256(b"data")),
    };
    let parts = vec![part.clone(); 1024];
    let index = FileIndex::build(Grouping::Fixed, &parts, DRAFT).unwrap();
    let mut wrong = part.clone();
    wrong.length -= 1;
    assert!(index.splice(1023..1024, &[wrong], DRAFT).is_err());
    assert!(index.splice(0..0, &[part], DRAFT).is_err());
    assert!(index.splice(0..1025, &[], DRAFT).is_err());
    assert!(index.splice(0..1, &[], FormatPolicy::DurableOnly).is_err());
    assert_eq!(check(&index, Grouping::Fixed, &parts), 3);

    let raw = vec![0; MAX_NODE_BYTES + 1];
    let expected = ObjectRef::public(Cid::from_draft_sha256(&raw));
    for (reference, fault) in [
        (index.root(), collective_object::FaultAttribution::Peer),
        (&expected, collective_object::FaultAttribution::PostCid),
    ] {
        let error = IndexNode::decode_root(reference, &raw, Grouping::Fixed, DRAFT).unwrap_err();
        assert_eq!(error.fault_attribution(), fault);
    }
}
