use std::collections::BTreeSet;

use super::*;

pub(super) const CLIP: &str = "archive/clip.bin";
pub(super) const ALBUM: &str = "archive/album";

fn clean(row: &Value, buffers: &[&[u8]]) -> Batch {
    let names: Vec<_> = (0..num(&row["names"]))
        .rev()
        .map(|i| {
            let mut name = format!("n{i:07}");
            if row["rename"][0] == name {
                name = text(&row["rename"][1]).to_owned();
            }
            format!("{ALBUM}/{name}")
        })
        .collect();
    let mut entries: Vec<_> = names
        .iter()
        .map(|path| Input::File { path, buffers: &[] })
        .collect();
    entries.push(Input::File {
        path: CLIP,
        buffers,
    });
    entries.push(Input::File {
        path: ".keep",
        buffers: &[],
    });
    build_snapshot(&entries, INPUT_LIMITS).unwrap()
}

// Deliberately follow just the verified envelope, not the writer's inventory
// or the reader's page selection. Old editions may still be in `objects`.
pub(super) fn reachable<'a>(root: &Cid, objects: &'a Objects) -> BTreeMap<Cid, &'a [u8]> {
    let mut result = BTreeMap::new();
    let mut pending = vec![root.clone()];
    while let Some(cid) = pending.pop() {
        if result.contains_key(&cid) {
            continue;
        }
        let raw = objects.get(&cid).expect("missing reachable object");
        let envelope =
            verify_and_decode_envelope(&cid, raw, &ObjectBounds::PUBLIC_V1, POLICY).unwrap();
        pending.extend_from_slice(envelope.links());
        result.insert(cid, raw.as_slice());
    }
    result
}

fn size(buffers: &[&[u8]]) -> u64 {
    buffers.iter().map(|b| b.len() as u64).sum()
}

fn apply(f: &Fixtures, root: &Cid, objects: &Objects, length: &mut u64, step: &Value) -> Batch {
    let mut reader = local(root, objects);
    for key in ["add", "remove", "rename"] {
        if let Some(change) = step.get(key) {
            let (name, edit) = match key {
                "add" => (text(change), Edit::AddFile(&[])),
                "remove" => (text(change), Edit::Remove),
                "rename" => (text(&change[0]), Edit::Rename(text(&change[1]))),
                _ => unreachable!(),
            };
            return ready(reader.edit(&format!("{ALBUM}/{name}"), edit)).unwrap();
        }
    }
    if let Some(runs) = step.get("replace") {
        let buffers = f.buffers(runs);
        *length = size(&buffers);
        return ready(reader.edit(CLIP, Edit::ReplaceFile(&buffers))).unwrap();
    }
    let (range, buffers) = if let Some(runs) = step.get("append") {
        (*length..*length, f.buffers(runs))
    } else if let Some(runs) = step.get("prepend") {
        (0..0, f.buffers(runs))
    } else if let Some(n) = step.get("trim") {
        (*length - num(n)..*length, Vec::new())
    } else {
        (0..num(&step["drop"]), Vec::new())
    };
    *length = *length - (range.end - range.start) + size(&buffers);
    ready(reader.edit(
        CLIP,
        Edit::Splice {
            range,
            insert: &buffers,
        },
    ))
    .unwrap()
}

#[test]
fn every_clean_and_incremental_checkpoint_matches_the_entire_committed_graph() {
    let f = Fixtures::load();
    let mut imports = BTreeMap::new();
    for row in array(&f.manifest["checkpoints"]) {
        let id = text(&row["id"]);
        let buffers = f.buffers(&row["buffers"]);
        let batch = clean(row, &buffers);
        let root = cid(&row["root"]);
        assert_eq!(batch.root, root, "{id}");
        let expected = reachable(&root, &f.objects);
        assert_eq!(expected.len() as u64, num(&row["objects"]), "{id}");
        assert!(
            reachable(&batch.root, &batch.objects) == expected,
            "clean {id}"
        );
        assert!(imports.insert(id, (batch, size(&buffers))).is_none());
    }
    assert_eq!(imports.len(), 16);
    let histories = array(&f.manifest["histories"]);
    assert_eq!(
        histories
            .iter()
            .map(|h| array(&h["edits"]).len())
            .collect::<Vec<_>>(),
        [15, 6, 11]
    );
    let mut compared = BTreeSet::new();
    for history in histories {
        let (original, len) = &imports[text(&history["from"])];
        let mut length = *len;
        let mut root = original.root.clone();
        let mut retained = original.objects.clone();
        for step in array(&history["edits"]) {
            let edited = apply(&f, &root, &retained, &mut length, step);
            root = edited.root;
            retained.extend(edited.objects);
            let id = text(&step["expect"]);
            let (clean, _) = &imports[id];
            assert_eq!(root, clean.root, "{step}");
            let actual = reachable(&root, &retained);
            assert!(
                actual == reachable(&clean.root, &clean.objects),
                "incremental {step}"
            );
            assert!(actual == reachable(&root, &f.objects), "committed {step}");
            compared.insert(id);
        }
        assert!(
            reachable(&original.root, &retained) == reachable(&original.root, &original.objects)
        );
        ready(local(&original.root, &retained).read_range(CLIP, 0..10)).unwrap();
    }
    assert_eq!(compared, imports.keys().copied().collect());
}

#[test]
fn retained_old_and_edited_files_match_a_byte_array_without_traffic() {
    let f = Fixtures::load();
    let checkpoint = array(&f.manifest["checkpoints"])
        .iter()
        .find(|r| r["id"] == "indexed")
        .unwrap();
    let buffers = f.buffers(&checkpoint["buffers"]);
    let mut original = clean(checkpoint, &buffers);
    let before = buffers.concat();
    let mut after = before.clone();
    after.splice(65_530..65_590, *b"new bytes");
    let edit = Edit::Splice {
        range: 65_530..65_590,
        insert: &[b"new", b" bytes"],
    };
    let edited = ready(local(&original.root, &original.objects).edit(CLIP, edit)).unwrap();
    original.objects.extend(edited.objects);
    let fresh = clean(checkpoint, &[&after]);
    assert_eq!(edited.root, fresh.root);
    assert!(reachable(&edited.root, &original.objects) == reachable(&fresh.root, &fresh.objects));

    let mut traffic = 0;
    let objects = &original.objects;
    for (root, expected) in [(edited.root, after), (original.root, before)] {
        let mut reader = Reader::new(root, LIMITS, async |cid: &Cid| {
            if let Some(raw) = objects.get(cid) {
                return Ok(Bytes::Local(raw.as_slice()));
            }
            traffic += 1;
            Err("unexpected remote lookup")
        });
        for range in [
            0..65_536,
            65_527..65_605,
            expected.len() - 9..expected.len(),
        ] {
            let bytes =
                ready(reader.read_range(CLIP, range.start as u64..range.end as u64)).unwrap();
            assert!(bytes == expected[range]);
        }
        assert!(ready(reader.read_file(CLIP)).unwrap() == expected);
        ready(reader.verify_tree()).unwrap();
    }
    assert_eq!(traffic, 0);
}

#[test]
fn full_read_above_flat_byte_limit_includes_every_repeat_and_the_tail() {
    let f = Fixtures::load();
    let row = array(&f.manifest["checkpoints"])
        .iter()
        .find(|r| r["id"] == "byte-overflow")
        .unwrap();
    let buffers = f.buffers(&row["buffers"]);
    let root = cid(&row["root"]);
    let mut reader = local(&root, &f.objects);
    let bytes = ready(reader.read_file(CLIP)).unwrap();
    assert_eq!(bytes.len(), (256 << 20) + 1);
    let mut rest = bytes.as_slice();
    for expected in buffers {
        let (block, tail) = rest.split_at(expected.len());
        assert!(block == expected);
        rest = tail;
    }
    assert!(rest.is_empty());
}

#[test]
fn empty_directories_duplicate_content_and_rejected_imports() {
    let a = Input::File {
        path: "a/file",
        buffers: &[b"abc"],
    };
    let b = Input::File {
        path: "a/copy",
        buffers: &[b"a", b"bc"],
    };
    let empty = Input::Directory { path: "empty" };
    let snapshot = build_snapshot(&[b, empty, a], INPUT_LIMITS).unwrap();
    let mut reader = local(&snapshot.root, &snapshot.objects);
    assert_eq!(
        ready(reader.lookup("a/file")).unwrap(),
        ready(reader.lookup("a/copy")).unwrap()
    );
    assert!(
        ready(ready(reader.list("empty")).unwrap().next())
            .unwrap()
            .is_none()
    );
    let added = ready(reader.edit("other", Edit::AddDirectory)).unwrap();
    let imported = build_snapshot(
        &[a, b, Input::Directory { path: "other" }, empty],
        INPUT_LIMITS,
    )
    .unwrap();
    assert_eq!(added.root, imported.root);
    assert!(ready(reader.edit("a/file", Edit::Rename("COPY"))).is_err());
    for other in [
        a,
        Input::Directory { path: "a/file" },
        Input::Directory {
            path: "a/file/child",
        },
        Input::Directory { path: "A" },
        Input::Directory { path: "../outside" },
    ] {
        assert!(build_snapshot(&[a, other], INPUT_LIMITS).is_err());
    }
    for limits in [
        SnapshotLimits {
            max_entries: 3,
            ..INPUT_LIMITS
        },
        SnapshotLimits {
            max_content_bytes: 5,
            ..INPUT_LIMITS
        },
    ] {
        assert!(matches!(
            build_snapshot(&[a, b, empty], limits),
            Err(Error::ResourceLimit)
        ));
    }
}
