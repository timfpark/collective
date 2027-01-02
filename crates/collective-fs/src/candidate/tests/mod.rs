//! The only I/O here is reading the checked-in examples. Select and pin
//! the isolated table before opening the manifest or any object.

mod editions;
mod history;
mod reads;

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use collective_object::{
    Cid, CidVersion, HashAlgorithm, ObjectBounds, ObjectKey, ObjectRef, UnsupportedCodecReason,
    verify_and_decode_envelope,
};
use serde_json::{Value, json};

use super::build::{Batch, Input, Writer, build_snapshot};
use super::file::Gear;
use super::reader::{Bytes, Edit, Limits, ReadError, Reader};
use super::*;
use crate::draft::snapshot::SnapshotLimits;

const LIMITS: Limits = Limits {
    max_objects: 100_000,
    max_bytes: 2 << 30,
    max_work: 2_000_000,
};
const INPUT_LIMITS: SnapshotLimits = SnapshotLimits {
    max_entries: 1_100_000,
    max_content_bytes: 2 << 30,
};

type Objects = BTreeMap<Cid, Vec<u8>>;

fn ready<F: Future>(future: F) -> F::Output {
    let Poll::Ready(result) = pin!(future).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("in-memory lookup blocked");
    };
    result
}

fn local<'a>(
    root: &Cid,
    objects: &'a Objects,
) -> Reader<impl AsyncFnMut(&Cid) -> Result<Bytes<&'a [u8]>, &'static str>> {
    Reader::new(root.clone(), LIMITS, async move |cid: &Cid| {
        objects
            .get(cid)
            .map(|raw| Bytes::Local(raw.as_slice()))
            .ok_or("UnavailableLocally")
    })
}

fn array(value: &Value) -> &[Value] {
    value.as_array().unwrap()
}

fn text(value: &Value) -> &str {
    value.as_str().unwrap()
}

fn num(value: &Value) -> u64 {
    value.as_u64().unwrap()
}

fn cid(value: &Value) -> Cid {
    let cid = Cid::from_text_with_policy(text(value), POLICY).unwrap();
    assert_eq!(cid.to_text(), text(value));
    cid
}

fn unhex(s: &str) -> Vec<u8> {
    assert!(s.len().is_multiple_of(2));
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn expand(value: &Value) -> Vec<u8> {
    if let Some(s) = value.as_str() {
        return unhex(s);
    }
    let mut bytes = Vec::new();
    for item in array(value) {
        if let Some(s) = item.as_str() {
            bytes.extend(unhex(s));
        } else {
            bytes.extend(unhex(text(&item["repeat"])).repeat(num(&item["count"]) as usize));
        }
    }
    bytes
}

struct Fixtures {
    manifest: Value,
    objects: Objects,
    ids: BTreeMap<String, Cid>,
    content: BTreeMap<String, Vec<u8>>,
}

fn directory() -> &'static Path {
    Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../spec/vectors/candidate-public-filesystem-v1"
    ))
}

impl Fixtures {
    fn load() -> Self {
        let table: Value =
            serde_json::from_slice(&fs::read(directory().join("bindings.json")).unwrap()).unwrap();
        assert_eq!(table["table_version"], 1);
        assert_eq!(table["status"], "test-only");
        assert_eq!(
            table["object_bindings"],
            "../public-object-v1/bindings.json"
        );
        assert_eq!(unhex(text(&table["symbols"]["FS_NS"])), FS_NS);
        let schemas = table["schemas"].as_object().unwrap();
        assert_eq!(schemas.len(), 7);
        for name in [
            "directory",
            "directory-leaf",
            "directory-index",
            "inline-file",
            "flat-file",
            "file-index",
            "data",
        ] {
            assert_eq!(schemas[name], json!({"type":name, "version":"1"}));
        }
        let manifest: Value =
            serde_json::from_slice(&fs::read(directory().join("manifest.json")).unwrap()).unwrap();
        assert_eq!(manifest["format"], "candidate-public-filesystem-v1");
        assert_eq!(manifest["bindings"], "bindings.json");
        assert_eq!(manifest["status"], "test-only");
        assert_eq!(manifest["table_version"], 1);
        let mut objects = Objects::new();
        let mut ids = BTreeMap::new();
        let mut content = BTreeMap::new();
        for group in ["valid", "boundary", "contextual", "malformed"] {
            for row in array(&manifest[group]) {
                let id = text(&row["id"]);
                let raw = fs::read(directory().join(text(&row["file"]))).unwrap();
                let key = cid(&row["cid"]);
                assert!(ids.insert(id.to_owned(), key.clone()).is_none());
                if group != "malformed" || row["expected_error"]["step"] != 1 {
                    objects.insert(key, raw);
                }
                if let Some(hex) = row["value"].get("content_hex") {
                    content.insert(id.to_owned(), expand(hex));
                }
            }
        }
        Self {
            manifest,
            objects,
            ids,
            content,
        }
    }

    fn buffers(&self, runs: &Value) -> Vec<&[u8]> {
        array(runs)
            .iter()
            .flat_map(|run| {
                std::iter::repeat_n(
                    self.content[text(&run[0])].as_slice(),
                    num(&run[1]) as usize,
                )
            })
            .collect()
    }
}

fn numbered(i: u64, child: &Cid) -> DirectoryEntry {
    DirectoryEntry {
        name: format!("n{i:07}"),
        kind: EntryKind::File,
        child: ObjectRef::public(child.clone()),
    }
}

fn entries(value: &Value) -> Vec<DirectoryEntry> {
    let mut entries = Vec::new();
    for e in array(&value["entries"]) {
        let child = cid(&e["cid"]);
        if let Some(start) = e["numbered"].as_u64() {
            entries.extend((start..start + num(&e["count"])).map(|i| numbered(i, &child)));
        } else {
            entries.push(DirectoryEntry {
                name: text(&e["name"]).into(),
                kind: match text(&e["kind"]) {
                    "directory" => EntryKind::Directory,
                    "file" => EntryKind::File,
                    other => panic!("unknown kind {other}"),
                },
                child: ObjectRef::public(child),
            });
        }
    }
    entries
}

fn logical(value: &Value) -> Entity {
    match text(&value["schema"]) {
        "inline-file" => Entity::Inline(expand(&value["content_hex"])),
        "data" => Entity::Data(expand(&value["content_hex"])),
        "directory" => Entity::Directory(entries(value)),
        "directory-leaf" => Entity::Leaf(entries(value)),
        "directory-index" => Entity::DirectoryIndex {
            height: num(&value["height"]),
            spans: array(&value["spans"])
                .iter()
                .map(|s| Span {
                    names: num(&s["names"]),
                    first: text(&s["first"]).into(),
                    last: text(&s["last"]).into(),
                    child: ObjectRef::public(cid(&s["cid"])),
                })
                .collect(),
        },
        "flat-file" | "file-index" => Entity::Manifest(Manifest {
            height: value["height"].as_u64().unwrap_or(0),
            total: num(&value["total"]),
            children: array(&value["children"])
                .iter()
                .flat_map(|c| {
                    let part = Child {
                        length: num(&c["length"]),
                        width: c["width"].as_u64().unwrap_or(0),
                        parts: c["parts"].as_u64().unwrap_or(1),
                        child: ObjectRef::public(cid(&c["cid"])),
                    };
                    std::iter::repeat_n(part, c["repeat"].as_u64().unwrap_or(1) as usize)
                })
                .collect(),
        }),
        other => panic!("unknown schema {other}"),
    }
}

fn failure(error: &Error) -> Value {
    let (mut value, step, fault) = match error {
        Error::BoundsExceeded {
            field,
            actual,
            limit,
        } => {
            let actual = if *actual > (1 << 53) - 1 {
                json!(actual.to_string())
            } else {
                json!(actual)
            };
            (
                json!({"code":"BoundsExceeded", "field":field, "actual":actual, "limit":limit}),
                6,
                "PostCid".into(),
            )
        }
        Error::Object { step, source } => {
            let value = match source {
                ObjectError::CidMismatch { actual, .. } => {
                    json!({"code":"CidMismatch","computed_cid":actual.to_text()})
                }
                ObjectError::MalformedEncoding { .. } => json!({"code":"MalformedEncoding"}),
                ObjectError::KeyInPlaintext => json!({"code":"KeyInPlaintext"}),
                ObjectError::ReferenceCodecMismatch => json!({"code":"ReferenceCodecMismatch"}),
                ObjectError::WrongEntityType => json!({"code":"WrongEntityType"}),
                ObjectError::UnsupportedHashAlgorithm { algorithm } => {
                    json!({"code":"UnsupportedHashAlgorithm","id":format!("{:02x}",algorithm.as_u8())})
                }
                ObjectError::DraftNotAllowed { id }
                | ObjectError::UnsupportedCodec {
                    id,
                    reason: UnsupportedCodecReason::DraftNotAllowed,
                    ..
                } => json!({"code":"DraftNotAllowed","id":format!("{id:02x}")}),
                ObjectError::UnsupportedCodec { stage, id, .. } => {
                    json!({"code":"UnsupportedCodec","stage":format!("{stage:?}"),"id":format!("{id:02x}")})
                }
                ObjectError::UnsortedOrDuplicateLinks { index, kind } => {
                    json!({"code":"UnsortedOrDuplicateLinks","index":index,"kind":format!("{kind:?}")})
                }
                ObjectError::UnsupportedSchema(s) => json!({
                    "code":"UnsupportedSchema","cid":s.cid.to_text(),
                    "namespace_uuid":format!("{:032x}",u128::from_be_bytes(s.namespace_uuid)),
                    "type":s.entity_type,"version":s.schema_version.to_string(),
                }),
                ObjectError::LinkMismatch { missing, extra } => json!({
                    "code":"LinkMismatch",
                    "missing":missing.iter().map(Cid::to_text).collect::<Vec<_>>(),
                    "extra":extra.iter().map(Cid::to_text).collect::<Vec<_>>(),
                }),
                other => panic!("unexpected failure {other}"),
            };
            (value, *step, format!("{:?}", source.fault_attribution()))
        }
        Error::ResourceLimit => panic!("unexpected input budget failure"),
    };
    value["step"] = json!(step);
    value["fault"] = json!(fault);
    value
}

#[test]
fn every_object_matches_fields_bytes_links_cid_or_first_failure() {
    let f = Fixtures::load();
    for group in ["valid", "boundary", "contextual", "malformed"] {
        for row in array(&f.manifest[group]) {
            let id = text(&row["id"]);
            let raw = fs::read(directory().join(text(&row["file"]))).unwrap();
            assert!(raw == expand(&row["raw_hex"]), "{id}");
            let expected = &f.ids[id];
            let actual = Cid::from_raw_bytes(CidVersion::V1, HashAlgorithm::SHA256, &raw).unwrap();
            assert_eq!(
                actual.to_text(),
                text(
                    row["expected_error"]
                        .get("computed_cid")
                        .unwrap_or(&row["cid"])
                ),
                "{id}"
            );
            let reference = if row["keyed"] == true {
                ObjectRef::keyed(
                    expected.clone(),
                    ObjectKey::from_array([0; ObjectKey::RECOMMENDED_LEN]),
                )
            } else {
                ObjectRef::public(expected.clone())
            };
            let decoded = Entity::decode(&reference, &raw, SchemaSet::Candidate);
            let host = verify_and_decode_envelope(expected, &raw, &ObjectBounds::PUBLIC_V1, POLICY);
            if let Some(links) = row.get("links") {
                assert_eq!(
                    host.expect(id).links(),
                    array(links).iter().map(cid).collect::<Vec<_>>(),
                    "{id}"
                );
            } else {
                assert!(host.is_err(), "{id}");
            }
            if group == "malformed" {
                let Err(error) = decoded else {
                    panic!("accepted {id}")
                };
                assert_eq!(failure(&error), row["expected_error"], "{id}");
            } else {
                let value = logical(&row["value"]);
                let decoded = decoded.expect(id);
                assert!(decoded == value, "{id} fields");
                for entity in [value, decoded] {
                    let object = entity.encode().expect(id);
                    assert_eq!(object.cid(), expected, "{id}");
                    assert!(object.raw_bytes() == raw, "{id} bytes");
                }
            }
        }
    }
}

fn build(f: &Fixtures, row: &Value) -> Result<Batch, Error> {
    if let Some(path) = row["chain"].as_str() {
        return build_snapshot(&[Input::File { path, buffers: &[] }], INPUT_LIMITS);
    }
    let mut writer = Writer::default();
    let root = if let Some(n) = row["numbered"].as_u64() {
        let empty = writer.file(&[])?;
        writer.directory((0..usize::try_from(n).unwrap()).map(|i| numbered(i as u64, &empty)))?
    } else {
        writer.file(&f.buffers(&row["buffers"]))?
    };
    Ok(writer.finish(root))
}

#[test]
fn gear_and_all_compact_builds() {
    let f = Fixtures::load();
    for row in array(&f.manifest["gear"]) {
        let bytes = expand(&row["content_hex"]);
        assert_eq!(
            Gear::default().scan(&bytes).unwrap_or(0),
            num(&row["first_cut"]) as usize,
            "{}",
            row["id"]
        );
    }
    for row in array(&f.manifest["builds"]) {
        let id = text(&row["id"]);
        let result = build(&f, row);
        if let Some(expected) = row.get("expected_error") {
            let Err(error) = result else {
                panic!("accepted {id}")
            };
            let mut value = failure(&error);
            value["step"] = json!("build");
            value["fault"] = json!("Input");
            assert_eq!(&value, expected, "{id}");
        } else {
            let batch = result.expect(id);
            assert_eq!(batch.root, f.ids[text(&row["root"])], "{id}");
            assert!(batch.objects[&batch.root] == f.objects[&batch.root], "{id}");
            let reached = history::reachable(&batch.root, &batch.objects);
            assert_eq!(reached.len() as u64, num(&row["objects"]), "{id}");
            assert_eq!(batch.objects.len(), reached.len(), "{id} leftovers");
            if let Some(path) = row["chain"].as_str() {
                let mut reader = local(&batch.root, &batch.objects);
                assert!(ready(reader.read_range(path, 0..0)).unwrap().is_empty());
                ready(reader.verify_tree()).unwrap();
            }
        }
    }
}
