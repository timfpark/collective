use super::*;

fn declaration(kind: EntryKind, cid: &Cid) -> Value {
    let kind = match kind {
        EntryKind::File => "file",
        EntryKind::Directory => "directory",
    };
    json!({"kind":kind, "cid":cid.to_text()})
}

fn listing(entries: &[DirectoryEntry]) -> Value {
    Value::Array(
        entries
            .iter()
            .map(|entry| {
                let mut value = declaration(entry.kind, entry.child.cid());
                value["name"] = json!(entry.name);
                value
            })
            .collect(),
    )
}

fn read_failure(error: ReadError<&str>, visits: &mut Vec<Cid>) -> Value {
    let request = |code| json!({"code":code, "step":0, "fault":"Request"});
    match error {
        ReadError::InvalidPath => request("InvalidPath"),
        ReadError::NotFile => request("NotFile"),
        ReadError::NotDirectory => request("NotDirectory"),
        ReadError::InvalidRange => request("InvalidRange"),
        ReadError::ResourceLimit => json!({"code":"ResourceLimit","step":"walk","fault":"Local"}),
        ReadError::Fetch { cid, source } => {
            assert_eq!(visits.last(), Some(&cid));
            json!({"code":source,"step":1,"fault":"Local","cid":cid.to_text()})
        }
        ReadError::Entity { cid, source } => {
            if cid.check_verifiable(POLICY).is_err() {
                // An unsupported target counts as an attempt but MUST NOT
                // be offered to the source.
                assert!(!visits.contains(&cid));
                visits.push(cid.clone());
            }
            assert_eq!(visits.last(), Some(&cid));
            failure(&source)
        }
        other => panic!("unexpected failure {other:?}"),
    }
}

#[test]
fn every_proof_has_the_exact_result_and_visits() {
    let f = Fixtures::load();
    let pages: BTreeMap<_, _> = ["valid", "boundary", "contextual"]
        .into_iter()
        .flat_map(|group| array(&f.manifest[group]))
        .filter(|row| row["value"].get("entries").is_some())
        .map(|row| (text(&row["id"]), entries(&row["value"])))
        .collect();
    for row in array(&f.manifest["reads"]) {
        let id = text(&row["id"]);
        let mut visits = Vec::new();
        let omitted = row["omit"].as_str().map(|name| &f.ids[name]);
        let root = f.ids[text(&row["root"])].clone();
        let limits = Limits {
            max_objects: row["max_objects"].as_u64().unwrap_or(LIMITS.max_objects),
            ..LIMITS
        };
        let objects = &f.objects;
        let result = ready(async {
            let mut reader = Reader::new(root, limits, async |key: &Cid| {
                key.check_verifiable(POLICY).expect("unsupported fetch");
                visits.push(key.clone());
                if Some(key) == omitted {
                    return Err("UnavailableLocally");
                }
                Ok(Bytes::Local(objects.get(key).expect(id).as_slice()))
            });
            match text(&row["operation"]) {
                "lookup" => Ok(match reader.lookup(text(&row["path"])).await? {
                    Some(target) => declaration(target.kind, &target.cid),
                    None => json!("Absent"),
                }),
                "list" => {
                    let mut cursor = reader.list(text(&row["path"])).await?;
                    let mut all = Vec::new();
                    loop {
                        match cursor.next().await {
                            Ok(Some(entries)) => {
                                assert!((1..=32).contains(&entries.len()));
                                all.extend(entries);
                                if let Some(n) = row["window"].as_u64() {
                                    assert_eq!(all.len() as u64, n);
                                    break;
                                }
                            }
                            Ok(None) => break,
                            Err(error) => {
                                assert_eq!(cursor.next().await, Err(ReadError::InvalidListing));
                                return Err(error);
                            }
                        }
                    }
                    Ok(listing(&all))
                }
                "range" => {
                    let range = num(&row["range"][0])..num(&row["range"][1]);
                    let bytes = match row["path"].as_str() {
                        Some(path) => reader.read_range(path, range).await?,
                        None => reader.read_file_root(range).await?,
                    };
                    Ok(json!(bytes))
                }
                other => panic!("unexpected operation {other}"),
            }
        });
        if let Some(error) = row.get("expected_error") {
            assert_eq!(
                read_failure(result.expect_err(id), &mut visits),
                *error,
                "{id}"
            );
        } else {
            let expected = match text(&row["operation"]) {
                "range" => json!(expand(&row["expect"])),
                "list" => listing(
                    &array(&row["expect"]["entries"])
                        .iter()
                        .flat_map(|name| pages[text(name)].iter().cloned())
                        .collect::<Vec<_>>(),
                ),
                _ => row["expect"].clone(),
            };
            assert_eq!(result.expect(id), expected, "{id}");
        }
        let expected: Vec<_> = array(&row["visits"])
            .iter()
            .map(|v| f.ids.get(text(v)).cloned().unwrap_or_else(|| cid(v)))
            .collect();
        assert_eq!(visits, expected, "{id}");
    }
}

#[test]
fn origin_and_local_limits_do_not_turn_failures_into_absence() {
    let f = Fixtures::load();
    let root = &f.ids["root"];
    let mut local_damage = Reader::new(root.clone(), LIMITS, async |_: &Cid| {
        Ok::<_, ()>(Bytes::Local([0]))
    });
    assert!(matches!(
        ready(local_damage.lookup("missing")),
        Err(ReadError::CorruptLocalData { .. })
    ));
    let mut peer = Reader::new(root.clone(), LIMITS, async |_: &Cid| {
        Ok::<_, ()>(Bytes::Peer([0]))
    });
    assert!(matches!(
        ready(peer.lookup("missing")),
        Err(ReadError::Entity {
            source: Error::Object {
                step: 1,
                source: ObjectError::CidMismatch { .. }
            },
            ..
        })
    ));
    let mut unreachable = Reader::new(root.clone(), LIMITS, async |_: &Cid| {
        Err::<Bytes<&[u8]>, _>("Unreachable")
    });
    assert!(matches!(
        ready(unreachable.lookup("missing")),
        Err(ReadError::Fetch {
            source: "Unreachable",
            ..
        })
    ));
    for limits in [
        Limits {
            max_bytes: f.objects[root].len() as u64 - 1,
            ..LIMITS
        },
        Limits {
            max_work: 1,
            ..LIMITS
        },
    ] {
        let mut reader = Reader::new(root.clone(), limits, async |key: &Cid| {
            Ok::<_, ()>(Bytes::Local(f.objects[key].as_slice()))
        });
        assert_eq!(
            ready(reader.lookup("missing")),
            Err(ReadError::ResourceLimit)
        );
    }
}

#[test]
fn full_walk_checks_shared_paths_and_charges_repeated_occurrences() {
    let mut writer = Writer::default();
    let mut root = writer.file(&[b"shared"]).unwrap();
    for level in 0..8 {
        let kind = if level == 0 {
            EntryKind::File
        } else {
            EntryKind::Directory
        };
        root = writer
            .directory([0, 1].map(|i| DirectoryEntry {
                kind,
                ..numbered(i, &root)
            }))
            .unwrap();
    }
    let batch = writer.finish(root);
    ready(local(&batch.root, &batch.objects).verify_tree()).unwrap();
    let mut capture = local(&batch.root, &batch.objects);
    let limits = SnapshotLimits {
        max_entries: 510,
        max_content_bytes: 256 * 6,
    };
    let paths = ready(capture.read_snapshot(limits)).unwrap();
    assert_eq!(paths.len(), 510);
    assert_eq!(paths.values().flatten().count(), 256);
    for short in [
        SnapshotLimits {
            max_entries: 509,
            ..limits
        },
        SnapshotLimits {
            max_content_bytes: 256 * 6 - 1,
            ..limits
        },
    ] {
        assert_eq!(
            ready(capture.read_snapshot(short)).unwrap_err().source,
            ReadError::ResourceLimit
        );
    }
    let mut reader = Reader::new(
        batch.root.clone(),
        Limits {
            max_objects: batch.objects.len() as u64,
            ..LIMITS
        },
        async |key: &Cid| Ok::<_, ()>(Bytes::Local(batch.objects[key].as_slice())),
    );
    assert_eq!(ready(reader.verify_tree()), Err(ReadError::ResourceLimit));
}

#[test]
fn snapshot_rejects_an_oversized_file_before_fetching_any_data() {
    let mut writer = Writer::default();
    let file = writer.file(&[&[0; 16_385]]).unwrap();
    let root = writer.directory([numbered(1, &file)]).unwrap();
    let batch = writer.finish(root);
    let mut reader = Reader::new(batch.root.clone(), LIMITS, async |key: &Cid| {
        assert!(key == &batch.root || key == &file);
        Ok::<_, ()>(Bytes::Local(batch.objects[key].as_slice()))
    });
    let limits = SnapshotLimits {
        max_entries: 1,
        max_content_bytes: 16_384,
    };
    assert_eq!(
        ready(reader.read_snapshot(limits)).unwrap_err().source,
        ReadError::ResourceLimit
    );
}

#[test]
fn full_walk_checks_path_limits_before_opening_the_next_child() {
    for (count, width, field, actual, limit) in [
        (65, 1, "Components", 65, 64),
        (17, 255, "PathBytes", 4097, 4096),
    ] {
        let mut writer = Writer::default();
        let missing = writer.file(&[]).unwrap();
        let mut root = missing.clone();
        for depth in 0..count {
            root = writer
                .directory([DirectoryEntry {
                    name: "a".repeat(if depth == 0 { 1 } else { width }),
                    kind: if depth == 0 {
                        EntryKind::File
                    } else {
                        EntryKind::Directory
                    },
                    child: ObjectRef::public(root),
                }])
                .unwrap();
        }
        let mut batch = writer.finish(root);
        batch.objects.remove(&missing);
        let result = ready(local(&batch.root, &batch.objects).verify_tree());
        let Err(ReadError::Entity { source, .. }) = result else {
            panic!("expected path rejection, got {result:?}");
        };
        assert_eq!(
            source,
            Error::BoundsExceeded {
                field,
                actual,
                limit
            }
        );
    }
}
