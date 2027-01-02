use collective_object::{
    Commit, CommitBounds, CommitParentRef, CompressionCodec, Schema, WriteEncryption,
    decode_commit_object, encode_commit_object, encode_object, encode_uvarint,
};

use super::history::{ALBUM, CLIP, reachable};
use super::*;

const BOUNDS: ObjectBounds = ObjectBounds::PUBLIC_V1;
const HISTORY: CommitBounds = CommitBounds::PUBLIC_V1;

fn editions() -> (Fixtures, Value) {
    let mut f = Fixtures::load();
    let cases: Value =
        serde_json::from_slice(&fs::read(directory().join("editions.json")).unwrap()).unwrap();
    assert_eq!(cases["status"], STATUS);
    assert_eq!(cases["table_version"], 1);
    assert_eq!(cases["bindings"], "bindings.json");
    assert_eq!(
        cases["history_bindings"],
        "../public-history-v1/bindings.json"
    );
    let commits = array(&cases["commits"]);
    let [first, second] = commits else {
        panic!("expected the original and edited commits")
    };
    assert_eq!(first["id"], "wide");
    assert_eq!(second["id"], "split");
    assert_eq!(first["parents"], json!([]));
    assert_eq!(second["parents"], json!([first["cid"]]));
    assert_ne!(first["data_root"], second["data_root"]);
    let upgrade = &cases["upgrade"];
    for row in commits.iter().chain([&upgrade["leaf"], &upgrade["root"]]) {
        let raw = unhex(text(&row["raw_hex"]));
        assert!(f.objects.insert(cid(&row["cid"]), raw).is_none());
    }
    (f, cases)
}

fn checkpoint<'a>(f: &'a Fixtures, commit: &Value) -> &'a Value {
    array(&f.manifest["checkpoints"])
        .iter()
        .find(|row| row["id"] == commit["id"])
        .unwrap()
}

fn retain(root: &Cid, source: &Objects) -> Objects {
    reachable(root, source)
        .into_iter()
        .map(|(cid, raw)| (cid, raw.to_vec()))
        .collect()
}

fn open_commit(id: &Cid, raw: &[u8]) -> Result<Commit, ObjectError> {
    let (decoded, commit) = decode_commit_object(id, raw, None, &BOUNDS, &HISTORY, POLICY)?;
    assert_eq!(
        decoded.links(),
        std::slice::from_ref(commit.data_root().cid())
    );
    Ok(commit)
}

#[test]
fn both_readers_reopen_each_commit_with_only_its_own_retained_bytes() {
    let (f, cases) = editions();
    let first = &cases["commits"][0];
    let mut shared = reachable(&cid(&first["cid"]), &f.objects);
    let second = reachable(&cid(&cases["commits"][1]["cid"]), &f.objects);
    shared.retain(|id, _| second.contains_key(id));
    assert!(shared == reachable(&f.ids["names-257"], &f.objects));

    for row in array(&cases["commits"]).iter().rev() {
        let id = cid(&row["cid"]);
        let store = retain(&id, &f.objects);
        if row["id"] == "split" {
            assert!(!store.contains_key(&cid(&first["cid"])));
            assert!(!store.contains_key(&cid(&first["data_root"])));
        }
        let commit = open_commit(&id, &store[&id]).unwrap();
        let root = commit.data_root().cid();
        let tree = checkpoint(&f, row);
        assert_eq!(root, &cid(&tree["root"]));
        assert_eq!(row["kind"], "commit");
        assert_eq!(row["links"], json!([root.to_text()]));
        assert_eq!(row.get("author"), Some(&Value::Null));
        assert_eq!(row.get("committed_at"), Some(&Value::Null));
        let expected = Commit::new(
            ObjectRef::public(cid(&row["data_root"])),
            array(&row["parents"])
                .iter()
                .map(cid)
                .map(CommitParentRef::bare)
                .collect(),
            None,
            text(&row["message"]),
            None,
            &HISTORY,
        )
        .unwrap();
        assert_eq!(commit, expected);
        let written = encode_commit_object(
            &expected,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &BOUNDS,
            &HISTORY,
            POLICY,
        )
        .unwrap();
        assert_eq!(written.cid(), &id);
        assert_eq!(written.raw_bytes(), store[&id]);

        let clip = f.buffers(&tree["buffers"]).concat();
        for schemas in [SchemaSet::V1, SchemaSet::UpgradeFixture] {
            let mut reader = local(root, &store).with_schemas(schemas);
            assert!(ready(reader.read_file(CLIP)).unwrap() == clip);
            assert!(ready(reader.read_file(".keep")).unwrap().is_empty());
            assert!(
                ready(reader.read_file("archive/album/n0000256"))
                    .unwrap()
                    .is_empty()
            );
            let album = ready(reader.lookup(ALBUM)).unwrap().unwrap();
            assert_eq!(album.cid, f.ids["names-257"]);
            assert!(reachable(&album.cid, &store) == reachable(&album.cid, &f.objects));
            ready(reader.verify_tree()).unwrap();
            assert!(store == retain(&id, &f.objects));
        }
    }
}

#[test]
fn neither_reader_accepts_the_retired_namespace_even_under_a_v1_parent() {
    let f = Fixtures::load();
    let retired = 0xcd141aa5_c3a7_45ef_9d85_7216e6390c5a_u128.to_be_bytes();
    for schemas in [SchemaSet::V1, SchemaSet::UpgradeFixture] {
        for entity_type in TYPES {
            let id = &f.ids[&format!("retired-{entity_type}")];
            let schema = Schema {
                namespace_uuid: retired,
                entity_type,
                schema_version: 1,
            };
            assert!(matches!(
                Entity::decode(&ObjectRef::public(id.clone()), &f.objects[id], schemas),
                Err(error) if error == schema.unsupported(id).into()
            ));
        }
        let mut reader = local(&f.ids["retired-child"], &f.objects).with_schemas(schemas);
        assert_eq!(ready(reader.read_file("page")).unwrap(), b"1890");
        let note = &f.ids["retired-inline-file"];
        assert!(matches!(
            ready(reader.read_file("note")),
            Err(ReadError::Entity {
                cid,
                source: Error::Object {
                    step: 6,
                    source: ObjectError::UnsupportedSchema(_),
                },
            }) if cid == *note
        ));
    }
}

#[test]
fn incomplete_proof_corrupt_bytes_and_draft_links_are_not_absence() {
    let (f, cases) = editions();
    let id = cid(&cases["commits"][1]["cid"]);
    let mut store = retain(&id, &f.objects);
    let commit = open_commit(&id, &store[&id]).unwrap();
    let root = commit.data_root().cid();
    let gap = "archive/album/n0000255-";
    assert_eq!(ready(local(root, &store).lookup(gap)), Ok(None));
    let page = &f.ids["leaf-8"];
    store.remove(page).unwrap();
    assert_eq!(
        ready(local(root, &store).lookup(gap)),
        Err(ReadError::Fetch {
            cid: page.clone(),
            source: "UnavailableLocally"
        })
    );

    let data = &f.ids["split-data"];
    store.get_mut(data).unwrap()[0] ^= 1;
    assert!(matches!(
        ready(local(root, &store).read_file(CLIP)),
        Err(ReadError::CorruptLocalData { cid, source: ObjectError::CidMismatch { .. } }) if cid == *data
    ));
    let raw = store.get_mut(&id).unwrap();
    raw[2] = 0x82;
    let changed = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, raw).unwrap();
    assert_eq!(
        open_commit(&id, raw),
        Err(ObjectError::CidMismatch {
            expected: id,
            actual: changed.clone()
        })
    );
    assert_eq!(
        open_commit(&changed, raw),
        Err(ObjectError::DraftNotAllowed { id: 0x82 })
    );
}

#[test]
fn only_the_upgrade_fixture_reads_inline_v2_beside_an_unchanged_v1_tree() {
    let (f, cases) = editions();
    let first = &cases["commits"][0];
    let upgrade = &cases["upgrade"];
    let schema = Schema {
        namespace_uuid: FS_NS,
        entity_type: "inline-file",
        schema_version: 2,
    };
    assert_eq!(
        upgrade["schema"],
        json!({
            "namespace_uuid": format!("{:032x}", u128::from_be_bytes(FS_NS)),
            "type": schema.entity_type, "version": schema.schema_version.to_string(),
        })
    );
    let content = expand(&upgrade["content_hex"]);
    let mut fields = Vec::new();
    schema.encode_prefix(&mut fields).unwrap();
    let flag = fields.len();
    fields.push(0);
    encode_uvarint(content.len() as u64, &mut fields);
    fields.extend_from_slice(&content);
    let leaf = encode_object(
        &[],
        &fields,
        CompressionCodec::NONE,
        WriteEncryption::None,
        &BOUNDS,
        POLICY,
    )
    .unwrap();
    let mixed = Entity::Directory(vec![
        DirectoryEntry {
            name: "note".into(),
            kind: EntryKind::File,
            child: leaf.public_ref(),
        },
        DirectoryEntry {
            name: "previous".into(),
            kind: EntryKind::Directory,
            child: ObjectRef::public(cid(&first["data_root"])),
        },
    ])
    .encode()
    .unwrap();
    for (object, key) in [(&leaf, "leaf"), (&mixed, "root")] {
        assert_eq!(object.cid(), &cid(&upgrade[key]["cid"]));
        assert_eq!(object.raw_bytes(), f.objects[object.cid()]);
    }

    let root = mixed.cid();
    let mut store = retain(root, &f.objects);
    let clip = f.buffers(&checkpoint(&f, first)["buffers"]).concat();
    for schemas in [SchemaSet::V1, SchemaSet::UpgradeFixture] {
        let mut reader = local(root, &store).with_schemas(schemas);
        assert!(ready(reader.read_file("previous/archive/clip.bin")).unwrap() == clip);
        let result = ready(reader.read_file("note"));
        match schemas {
            SchemaSet::V1 => assert_eq!(
                result,
                Err(ReadError::Entity {
                    cid: leaf.cid().clone(),
                    source: schema.unsupported(leaf.cid()).into(),
                })
            ),
            SchemaSet::UpgradeFixture => {
                assert_eq!(result.unwrap(), content);
                ready(reader.verify_tree()).unwrap();
            }
        }
    }
    assert!(store == retain(root, &f.objects));
    let offset = leaf.raw_bytes().len() - fields.len() + flag;
    store.get_mut(leaf.cid()).unwrap()[offset] ^= 1;
    for schemas in [SchemaSet::V1, SchemaSet::UpgradeFixture] {
        let mut reader = local(root, &store).with_schemas(schemas);
        assert!(matches!(
            ready(reader.read_file("note")),
            Err(ReadError::CorruptLocalData { cid, .. }) if cid == *leaf.cid()
        ));
    }

    let raw = &store[leaf.cid()];
    let changed = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, raw).unwrap();
    let reference = ObjectRef::public(changed.clone());
    assert!(matches!(
        Entity::decode(&reference, raw, SchemaSet::V1),
        Err(error) if error == schema.unsupported(&changed).into()
    ));
    assert!(matches!(
        Entity::decode(&reference, raw, SchemaSet::UpgradeFixture),
        Err(Error::Object {
            step: 6,
            source: ObjectError::MalformedEncoding { .. }
        })
    ));
}
