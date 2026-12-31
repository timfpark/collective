//! Hand-built, partially available editions. Only the source sees requests.

use std::collections::BTreeMap;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use collective_fs::EntityError;
use collective_fs::draft::directory::{Directory, DirectoryEntry, EntryKind as Kind};
use collective_fs::draft::file::{Data, File, FilePart, FileSchema};
use collective_fs::draft::file_index::{FileIndex, Grouping, IndexNode};
use collective_fs::draft::reader::{DataReader, PageSource, ReadError, Reader, Resolved};
use collective_fs::draft::{EncodeEntity, FS_NAMESPACE_UUID, encode_entity};
use collective_object::{
    Cid, CompressionCodec, EncodedObject, FormatPolicy, ObjectBounds, ObjectEnvelope, ObjectError,
    ObjectKey, ObjectRef, SerializationCodec, WriteEncryption, encode_envelope,
    encode_object_with_serialization, verify_and_decode_envelope,
};

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const BOUNDS: ObjectBounds = ObjectBounds::DRAFT_DEFAULT;

fn ready<F: Future>(future: F) -> F::Output {
    let Poll::Ready(result) = pin!(future).poll(&mut Context::from_waker(Waker::noop())) else {
        panic!("in-memory source unexpectedly blocked");
    };
    result
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FetchError {
    UnavailableLocally,
    Unreachable,
    PeerNotFound,
}

type Reply = Result<Arc<[u8]>, FetchError>;

#[derive(Default)]
struct Source {
    objects: BTreeMap<Cid, Reply>,
    requests: Vec<Cid>,
}

impl Source {
    fn store(&mut self, object: EncodedObject) -> ObjectRef {
        let (cid, raw) = object.into_parts();
        self.objects.insert(cid.clone(), Ok(raw.into()));
        ObjectRef::public(cid)
    }

    fn add(&mut self, entity: &impl EncodeEntity) -> ObjectRef {
        self.store(
            encode_entity(entity, CompressionCodec::NONE, WriteEncryption::None, DRAFT).unwrap(),
        )
    }

    fn reader(&mut self, root: &ObjectRef) -> Reader<impl AsyncFnMut(&Cid) -> Reply> {
        Reader::new(root.clone(), DRAFT, async |cid| {
            self.requests.push(cid.clone());
            self.objects
                .get(cid)
                .cloned()
                .unwrap_or(Err(FetchError::UnavailableLocally))
        })
        .unwrap()
    }

    fn fetched(&mut self, expected: &[&ObjectRef]) {
        let cids: Vec<_> = expected.iter().map(|r| r.cid().clone()).collect();
        assert_eq!(std::mem::take(&mut self.requests), cids);
    }
}

fn directory(entries: &[(&str, Kind, &ObjectRef)]) -> Directory {
    Directory::new(
        entries
            .iter()
            .map(|&(name, kind, child)| DirectoryEntry {
                name: name.to_owned(),
                kind,
                child: child.clone(),
            })
            .collect(),
    )
    .unwrap()
}

fn part(child: &ObjectRef, length: u64) -> FilePart {
    FilePart {
        child: child.clone(),
        length,
    }
}

fn indexed(source: &mut Source, tree: &FileIndex) -> ObjectRef {
    for object in tree.nodes() {
        source.store(object.clone());
    }
    source.add(&directory(&[("scan", Kind::File, tree.root())]))
}

#[test]
fn experimental_files_are_opt_in_and_verify_even_the_unsliced_bytes() {
    for schema in [FileSchema::Inline1KiB, FileSchema::Inline16KiB] {
        let mut source = Source::default();
        let limit = schema.inline_limit();
        let first = source.add(&Data::new(&vec![1; limit]).unwrap());
        let last = source.add(&Data::new(b"end").unwrap());
        let head = part(&first, limit as u64);
        assert!(schema.multipart(vec![head.clone()]).is_err());
        assert!(schema.inline(&vec![1; limit + 1]).is_err());
        let file = source.add(&schema.multipart(vec![head, part(&last, 3)]).unwrap());
        let other = source.add(&schema.inline(&vec![2; limit]).unwrap());
        let root = source.add(&directory(&[
            ("scan", Kind::File, &file),
            ("sibling", Kind::File, &other),
        ]));
        assert!(matches!(
            ready(source.reader(&root).read_file("scan")),
            Err(ReadError::Entity {
                source: EntityError::UnsupportedSchema { .. },
                ..
            })
        ));
        source.fetched(&[&root, &file]);
        let read = |source: &mut Source| {
            ready(
                source
                    .reader(&root)
                    .with_file_schema(schema)
                    .read_range("scan", 0..1),
            )
        };
        assert_eq!(read(&mut source), Ok(vec![1]));
        source.fetched(&[&root, &file, &first]);
        let raw = source
            .objects
            .get_mut(first.cid())
            .unwrap()
            .as_mut()
            .unwrap();
        *Arc::make_mut(raw).last_mut().unwrap() ^= 1;
        assert!(matches!(
            read(&mut source),
            Err(ReadError::Entity {
                source: EntityError::Object(ObjectError::CidMismatch { .. }),
                ..
            })
        ));
        source.fetched(&[&root, &file, &first]);
    }
}

#[test]
fn a_verified_flat_root_needs_only_the_selected_leaves_and_never_returns_a_prefix() {
    let mut source = Source::default();
    let first = source.add(&Data::new(&vec![1; 16_384]).unwrap());
    let last = source.add(&Data::new(b"end").unwrap());
    let schema = FileSchema::Inline16KiB;
    let entry = source.add(
        &schema
            .multipart(vec![
                part(&first, 16_384),
                part(&last, 3),
                part(&first, 16_384),
            ])
            .unwrap(),
    );
    let root = source.add(&directory(&[("scan", Kind::File, &entry)]));
    let Resolved::File(file) = ready(
        source
            .reader(&root)
            .with_file_schema(schema)
            .resolve("scan"),
    )
    .unwrap() else {
        panic!("expected a file");
    };
    source.fetched(&[&root, &entry]);
    assert_eq!(
        ready(
            source
                .reader(&root)
                .read_file_root(&file, Some(16_383..16_388))
        ),
        Ok(b"\x01end\x01".to_vec())
    );
    source.fetched(&[&first, &last]);
    source.objects.remove(last.cid());
    assert!(matches!(
        ready(source.reader(&root).read_file_root(&file, None)),
        Err(ReadError::Fetch { cid, source: FetchError::UnavailableLocally }) if &cid == last.cid()
    ));
    source.fetched(&[&first, &last]);
}

#[test]
fn a_separate_leaf_reader_must_still_meet_the_verified_parent_length() {
    struct Short;
    impl DataReader for Short {
        type Error = FetchError;

        async fn read_data(&mut self, _: &FilePart) -> Result<Data, ReadError<FetchError>> {
            Ok(Data::new(b"short").unwrap())
        }
    }

    let child = Source::default().add(&Data::new(b"short").unwrap());
    let file = File::from_parts(vec![part(&child, 4097)]).unwrap();
    assert!(matches!(
        ready(file.read_verified_range(Some(0..1), &mut Short)),
        Err(ReadError::Entity { cid, .. }) if &cid == child.cid()
    ));
}

#[test]
fn an_empty_index_is_a_file_but_not_a_data_leaf() {
    let mut source = Source::default();
    let empty = FileIndex::build(Grouping::Fixed, &[], DRAFT).unwrap();
    let root = indexed(&mut source, &empty);
    assert_eq!(
        ready(
            source
                .reader(&root)
                .read_indexed("scan", Grouping::Fixed, None)
        ),
        Ok(vec![])
    );
    source.fetched(&[&root, empty.root()]);

    let broken = FileIndex::build(Grouping::Fixed, &[part(empty.root(), 1)], DRAFT).unwrap();
    let root = indexed(&mut source, &broken);
    assert!(matches!(
        ready(source.reader(&root).read_indexed("scan", Grouping::Fixed, None)),
        Err(ReadError::Entity { cid, source: EntityError::Object(ObjectError::MalformedEncoding { .. }) })
            if &cid == empty.root().cid()
    ));
}

#[test]
fn indexed_seeks_fetch_only_intersecting_nodes_and_data_and_preserve_the_old_root() {
    let mut source = Source::default();
    let leaves: Vec<_> = (0..257_u16)
        .map(|n| source.add(&Data::new(&n.to_be_bytes()).unwrap()))
        .collect();
    let parts: Vec<_> = leaves.iter().map(|r| part(r, 2)).collect();
    let tree = FileIndex::build(Grouping::Fixed, &parts, DRAFT).unwrap();
    let root = indexed(&mut source, &tree);
    let file = tree.root();
    let raw = |r: &ObjectRef| source.objects[r.cid()].as_ref().unwrap().clone();
    let top = IndexNode::decode_root(file, &raw(file), Grouping::Fixed, DRAFT).unwrap();
    let branch = |i: usize| &top.entries()[i].child;
    let left = top.decode_child(0, &raw(branch(0)), DRAFT).unwrap();
    let right = top.decode_child(1, &raw(branch(1)), DRAFT).unwrap();
    let page = |i: usize| &left.entries()[i].child;
    let tail = &right.entries()[0].child;
    let read = |s: &mut Source, r| {
        ready(
            s.reader(&root)
                .read_indexed("scan", Grouping::Fixed, Some(r)),
        )
    };

    assert_eq!(read(&mut source, 0..1), Ok(vec![0]));
    source.fetched(&[&root, file, branch(0), page(0), &leaves[0]]);
    assert_eq!(read(&mut source, 247..248), Ok(vec![123]));
    source.fetched(&[&root, file, branch(0), page(7), &leaves[123]]);
    assert_eq!(read(&mut source, 512..512), Ok(vec![]));
    source.fetched(&[&root, file]);
    assert!(matches!(
        read(&mut source, 514..515),
        Err(ReadError::InvalidRange { .. })
    ));
    source.fetched(&[&root, file]);
    assert_eq!(read(&mut source, 511..513), Ok(vec![255, 1]));
    source.fetched(&[
        &root,
        file,
        branch(0),
        branch(1),
        page(15),
        tail,
        &leaves[255],
        &leaves[256],
    ]);
    let shorter = tree.splice(256..257, &[], DRAFT).unwrap();
    let changed = indexed(&mut source, &shorter);
    assert_eq!(
        ready(
            source
                .reader(&changed)
                .read_indexed("scan", Grouping::Fixed, Some(511..512))
        ),
        Ok(vec![255])
    );
    source.requests.clear();
    let missing = source.objects.remove(branch(0).cid()).unwrap();
    assert_eq!(read(&mut source, 513..514), Ok(vec![0]));
    source.fetched(&[&root, file, branch(1), tail, &leaves[256]]);
    assert_eq!(
        read(&mut source, 1..2),
        Err(ReadError::Fetch {
            cid: branch(0).cid().clone(),
            source: FetchError::UnavailableLocally
        })
    );
    source.fetched(&[&root, file, branch(0)]);
    source
        .objects
        .insert(branch(0).cid().clone(), Ok(Arc::from([0])));
    assert!(matches!(
        read(&mut source, 1..2),
        Err(ReadError::Entity {
            source: EntityError::Object(ObjectError::CidMismatch { .. }),
            ..
        })
    ));
    source.objects.insert(branch(0).cid().clone(), missing);
    assert_eq!(read(&mut source, 1..2), Ok(vec![0]));
}

#[test]
fn page_offers_stop_at_the_range_end_and_at_an_unverified_parent() {
    struct Pages<'a> {
        source: &'a mut Source,
        offered: &'a mut Vec<Cid>,
    }
    impl PageSource for Pages<'_> {
        type Bytes = Arc<[u8]>;
        type Error = FetchError;

        async fn fetch_page(
            &mut self,
            cid: &Cid,
            ready: &[Cid],
        ) -> Result<Self::Bytes, ReadError<FetchError>> {
            self.source.requests.push(cid.clone());
            self.offered.extend_from_slice(ready);
            self.source.objects[cid]
                .clone()
                .map_err(|source| ReadError::Fetch {
                    cid: cid.clone(),
                    source,
                })
        }
    }

    let mut source = Source::default();
    let parts: Vec<_> = (0..49)
        .map(|n| part(&source.add(&Data::new(&[n]).unwrap()), 1))
        .collect();
    let tree = FileIndex::build(Grouping::Fixed, &parts, DRAFT).unwrap();
    let root = indexed(&mut source, &tree);
    let file = tree.root();
    let node = IndexNode::decode_root(
        file,
        source.objects[file.cid()].as_ref().unwrap(),
        Grouping::Fixed,
        DRAFT,
    )
    .unwrap();
    let mut offered = Vec::new();
    let read = |root, source: &mut Source, offered: &mut Vec<Cid>| {
        let mut reader = Reader::from_page_source(root, DRAFT, Pages { source, offered }).unwrap();
        ready(reader.read_indexed("scan", Grouping::Fixed, Some(15..17)))
    };
    assert_eq!(read(root, &mut source, &mut offered), Ok(vec![15, 16]));
    assert_eq!(offered, [node.entries()[1].child.cid().clone()]);

    let broken = bad_links(&mut source, &node);
    let root = source.add(&directory(&[("scan", Kind::File, &broken)]));
    source.requests.clear();
    offered.clear();
    assert!(matches!(
        read(root.clone(), &mut source, &mut offered),
        Err(ReadError::Entity {
            source: EntityError::Object(ObjectError::LinkMismatch { .. }),
            ..
        })
    ));
    source.fetched(&[&root, &broken]);
    assert!(offered.is_empty());
}

#[test]
fn repeated_index_groups_and_data_are_fetched_once_but_counted_every_time() {
    let mut source = Source::default();
    let a = source.add(&Data::new(b"abc").unwrap());
    let b = source.add(&Data::new(b"x").unwrap());
    let parts: Vec<_> = [part(&a, 3), part(&b, 1)]
        .into_iter()
        .cycle()
        .take(64)
        .collect();
    for grouping in [Grouping::Fixed, Grouping::Anchored] {
        let tree = FileIndex::build(grouping, &parts, DRAFT).unwrap();
        let root = indexed(&mut source, &tree);
        let bytes = ready(source.reader(&root).read_indexed("scan", grouping, None)).unwrap();
        assert_eq!(bytes, b"abcx".repeat(32));
        assert_eq!(source.requests.len(), tree.nodes().count() + 3);
        source.requests.clear();
        assert!(matches!(
            ready(source.reader(&root).read_file("scan")),
            Err(ReadError::Entity {
                source: EntityError::UnsupportedSchema { .. },
                ..
            })
        ));
        source.requests.clear();
        let broken = FileIndex::build(grouping, &[part(&a, 2)], DRAFT).unwrap();
        let root = indexed(&mut source, &broken);
        assert!(matches!(
            ready(
                source
                    .reader(&root)
                    .read_indexed("scan", grouping, Some(0..1))
            ),
            Err(ReadError::Entity {
                source: EntityError::Object(ObjectError::MalformedEncoding { .. }),
                ..
            })
        ));
        source.requests.clear();
    }
}

#[test]
fn listing_and_reading_one_page_need_neither_siblings_nor_their_contents() {
    let mut source = Source::default();
    let page = source.add(&File::inline(b"1890").unwrap());
    let other_page = ObjectRef::public(Cid::from_draft_sha256(b"unavailable page"));
    let book = source.add(&directory(&[
        ("page-08.txt", Kind::File, &other_page),
        ("page-07.txt", Kind::File, &page),
    ]));
    let atlas = ObjectRef::public(Cid::from_draft_sha256(b"unavailable atlas"));
    let other_book = ObjectRef::public(Cid::from_draft_sha256(b"unavailable book"));
    let archive = directory(&[
        ("atlas", Kind::Directory, &atlas),
        ("maps", Kind::Directory, &other_book),
        ("town-history", Kind::Directory, &book),
    ]);
    let root = source.add(&archive);

    assert_eq!(ready(source.reader(&root).list("")), Ok(archive));
    source.fetched(&[&root]);
    let listing = ready(source.reader(&root).list("town-history")).unwrap();
    let names: Vec<_> = listing
        .entries()
        .iter()
        .map(|e| (e.name.as_str(), e.kind))
        .collect();
    assert_eq!(
        names,
        [("page-07.txt", Kind::File), ("page-08.txt", Kind::File)]
    );
    source.fetched(&[&root, &book]);

    let bytes = ready(source.reader(&root).read_file("town-history/page-07.txt")).unwrap();
    assert_eq!(bytes, b"1890");
    source.fetched(&[&root, &book, &page]);
    assert_eq!(
        ready(source.reader(&book).read_range("page-07.txt", 1..3)).unwrap(),
        b"89"
    );
    source.fetched(&[&book, &page]);
}

#[test]
fn ranges_use_decoded_offsets_and_reuse_parts_in_file_order() {
    let mut source = Source::default();
    let x = source.add(&Data::new(&[b'X'; 2049]).unwrap());
    let y = source.add(&Data::new(&[0, 0xff, 1]).unwrap());
    let file = File::from_parts(vec![part(&x, 2049), part(&y, 3), part(&x, 2049)]).unwrap();
    let book = source.add(&file);
    let root = source.add(&directory(&[("book", Kind::File, &book)]));

    assert_eq!(
        ready(source.reader(&root).resolve("book")),
        Ok(Resolved::File(file))
    );
    source.fetched(&[&root, &book]);
    let bytes = ready(source.reader(&root).read_file("book")).unwrap();
    assert_eq!(
        bytes,
        [&[b'X'; 2049][..], &[0, 0xff, 1], &[b'X'; 2049]].concat()
    );
    source.fetched(&[&root, &book, &x, &y]);
    let across = ready(source.reader(&root).read_range("book", 2048..2053)).unwrap();
    assert_eq!(across, [b'X', 0, 0xff, 1, b'X']);
    source.fetched(&[&root, &book, &x, &y]);

    source.objects.remove(x.cid());
    let middle = ready(source.reader(&root).read_range("book", 2049..2052)).unwrap();
    assert_eq!(middle, [0, 0xff, 1]);
    source.fetched(&[&root, &book, &y]);
    assert_eq!(
        ready(source.reader(&root).read_range("book", 1..1)),
        Ok(vec![])
    );
    source.fetched(&[&root, &book]);
    for (start, end) in [(3, 2), (0, 4102), (u64::MAX, u64::MAX)] {
        assert!(matches!(
            ready(source.reader(&root).read_range("book", start..end)),
            Err(ReadError::InvalidRange { length: 4101, .. })
        ));
        source.fetched(&[&root, &book]);
    }
    assert_eq!(
        ready(source.reader(&root).read_range("book", 2050..2053)),
        Err(ReadError::Fetch {
            cid: x.cid().clone(),
            source: FetchError::UnavailableLocally
        })
    );
    source.fetched(&[&root, &book, &y, &x]);
}

#[test]
fn unsafe_or_excessive_paths_fail_before_even_fetching_the_root() {
    let mut source = Source::default();
    let root = source.add(&directory(&[]));
    let longest = ("a".repeat(63) + "/").repeat(63) + &"b".repeat(64);
    for path in [
        "/x",
        "x/",
        "x//y",
        "x/./y",
        "x/../y",
        "x\\y",
        "C:/x",
        "x/CON.txt",
        "x/%2e",
        "x/\0",
        &"a".repeat(256),
        &("a/".repeat(64) + "b"),
        &format!("{longest}x"),
    ] {
        assert!(
            matches!(
                ready(source.reader(&root).resolve(path)),
                Err(ReadError::InvalidPath(_))
            ),
            "{path:?}"
        );
    }
    source.fetched(&[]);
    assert!(matches!(
        ready(source.reader(&root).resolve(&longest)),
        Err(ReadError::NameAbsent { .. })
    ));
    source.fetched(&[&root]);
    assert!(matches!(
        Reader::new(
            root,
            FormatPolicy::DurableOnly,
            async |_| Err::<Vec<u8>, _>(FetchError::Unreachable)
        ),
        Err(ObjectError::UnsupportedCidVersion { .. })
    ));
}

#[test]
fn only_a_checked_parent_can_prove_absence_or_a_wrong_path_kind() {
    let mut source = Source::default();
    let blank = source.add(&File::inline(b"").unwrap());
    let empty = source.add(&directory(&[]));
    let root = source.add(&directory(&[
        ("Blank", Kind::File, &blank),
        ("empty", Kind::Directory, &empty),
    ]));
    assert_eq!(ready(source.reader(&root).read_file("Blank")), Ok(vec![]));
    assert_eq!(
        ready(source.reader(&root).resolve("empty")),
        Ok(Resolved::Directory(directory(&[])))
    );
    source.fetched(&[&root, &blank, &root, &empty]);

    source.objects.remove(blank.cid());
    assert_eq!(
        ready(source.reader(&root).read_file("blank")),
        Err(ReadError::NameAbsent {
            directory: root.cid().clone(),
            name: "blank".to_owned()
        })
    );
    for path in ["Blank", "Blank/child"] {
        assert!(matches!(
            ready(source.reader(&root).list(path)),
            Err(ReadError::WrongKind {
                expected: Kind::Directory,
                declared: Kind::File,
                ..
            })
        ));
    }
    assert!(matches!(
        ready(source.reader(&root).read_file("empty")),
        Err(ReadError::WrongKind {
            expected: Kind::File,
            declared: Kind::Directory,
            ..
        })
    ));
    source.fetched(&[&root, &root, &root, &root]);
    assert_eq!(
        ready(source.reader(&root).read_file("Blank")),
        Err(ReadError::Fetch {
            cid: blank.cid().clone(),
            source: FetchError::UnavailableLocally
        })
    );
    for error in [FetchError::Unreachable, FetchError::PeerNotFound] {
        source.objects.insert(empty.cid().clone(), Err(error));
        assert_eq!(
            ready(source.reader(&root).resolve("empty/unknown")),
            Err(ReadError::Fetch {
                cid: empty.cid().clone(),
                source: error
            })
        );
    }
}

#[test]
fn a_wrong_child_schema_or_length_is_not_a_path_miss_or_a_cid_failure() {
    let mut source = Source::default();
    let dir = source.add(&directory(&[]));
    let data = source.add(&Data::new(b"short").unwrap());
    let file = source.add(&File::from_parts(vec![part(&data, 4097), part(&dir, 1)]).unwrap());
    let root = source.add(&directory(&[
        ("file", Kind::File, &file),
        ("not-a-file", Kind::File, &dir),
        ("not-a-directory", Kind::Directory, &data),
    ]));
    for (path, child) in [("not-a-file", &dir), ("not-a-directory", &data)] {
        assert!(matches!(
            ready(source.reader(&root).resolve(path)),
            Err(ReadError::Entity { cid, source: EntityError::Object(ObjectError::MalformedEncoding { .. }) })
                if &cid == child.cid()
        ));
    }
    for start in [0, 4097] {
        assert!(matches!(
            ready(source.reader(&root).read_range("file", start..start + 1)),
            Err(ReadError::Entity {
                source: EntityError::Object(ObjectError::MalformedEncoding { .. }),
                ..
            })
        ));
    }
    for damaged in [&root, &file, &data] {
        let original = source
            .objects
            .insert(damaged.cid().clone(), Ok(Arc::from([0])))
            .unwrap();
        assert!(matches!(
            ready(source.reader(&root).read_range("file", 0..1)),
            Err(ReadError::Entity { source: EntityError::Object(ObjectError::CidMismatch { expected, .. }), .. })
                if &expected == damaged.cid()
        ));
        source.objects.insert(damaged.cid().clone(), original);
    }
}

// Give intact fields the wrong visible links and a valid CID for those bytes.
fn bad_links(source: &mut Source, entity: &impl EncodeEntity) -> ObjectRef {
    let object =
        encode_entity(entity, CompressionCodec::NONE, WriteEncryption::None, DRAFT).unwrap();
    let (version, _, payload) =
        verify_and_decode_envelope(object.cid(), object.raw_bytes(), &BOUNDS, DRAFT)
            .unwrap()
            .into_parts();
    let envelope =
        ObjectEnvelope::new(version, vec![Cid::from_draft_sha256(b"extra")], payload).unwrap();
    let raw = encode_envelope(&envelope);
    let cid = Cid::from_draft_sha256(&raw);
    source.objects.insert(cid.clone(), Ok(raw.into()));
    ObjectRef::public(cid)
}

#[test]
fn link_checks_stop_at_the_failing_directory_file_or_data_object() {
    let mut source = Source::default();
    let data = bad_links(&mut source, &Data::new(&[0; 4097]).unwrap());
    let file = File::from_parts(vec![part(&data, 4097)]).unwrap();
    let broken = bad_links(&mut source, &file);
    let valid = source.add(&file);
    let dir = directory(&[
        ("broken", Kind::File, &broken),
        ("valid", Kind::File, &valid),
    ]);
    let bad_root = bad_links(&mut source, &dir);
    let root = source.add(&dir);

    for (start, path, child) in [
        (&bad_root, "absent", &bad_root),
        (&root, "broken", &broken),
        (&root, "valid", &data),
    ] {
        assert!(matches!(
            ready(source.reader(start).read_file(path)),
            Err(ReadError::Entity { cid, source: EntityError::Object(ObjectError::LinkMismatch { .. }) })
                if &cid == child.cid()
        ));
    }
    source.fetched(&[&bad_root, &root, &broken, &root, &valid, &data]);
}

#[test]
fn capabilities_follow_the_path_and_unknown_schemas_stay_distinct_from_permission_errors() {
    let mut source = Source::default();
    let key = ObjectKey::from_array([0; 32]);
    let encryption = |byte| WriteEncryption::DraftAeadV1 {
        key: &key,
        nonce: [byte; 16],
    };
    let file = source.store(
        encode_entity(
            &File::inline(b"ok").unwrap(),
            CompressionCodec::NONE,
            encryption(1),
            DRAFT,
        )
        .unwrap(),
    );
    let keyed = ObjectRef::keyed(file.cid().clone(), key.clone());
    let plain = source.add(&File::inline(b"plaintext").unwrap());
    let downgrade = ObjectRef::keyed(plain.cid().clone(), key.clone());
    let unknown = source.store(
        encode_object_with_serialization(
            &[],
            &[FS_NAMESPACE_UUID.as_slice(), b"\x04file\x02"].concat(),
            SerializationCodec::DRAFT_NAMESPACED_V1,
            CompressionCodec::NONE,
            WriteEncryption::None,
            &BOUNDS,
            DRAFT,
        )
        .unwrap(),
    );
    let private = directory(&[
        ("file", Kind::File, &keyed),
        ("downgrade", Kind::File, &downgrade),
        ("unknown", Kind::File, &unknown),
    ]);
    let public = source
        .store(encode_entity(&private, CompressionCodec::NONE, encryption(2), DRAFT).unwrap());
    assert_eq!(
        ready(source.reader(&public).read_file("file")),
        Err(ReadError::Entity {
            cid: public.cid().clone(),
            source: EntityError::Object(ObjectError::MissingPermission)
        })
    );
    let root = ObjectRef::keyed(public.cid().clone(), key);
    assert_eq!(
        ready(source.reader(&root).read_file("file")).unwrap(),
        b"ok"
    );
    source.fetched(&[&public, &root, &file]);
    assert_eq!(
        ready(source.reader(&root).read_file("downgrade")),
        Err(ReadError::Entity {
            cid: plain.cid().clone(),
            source: EntityError::Object(ObjectError::ReferenceCodecMismatch)
        })
    );
    assert!(matches!(
        ready(source.reader(&root).read_file("unknown")),
        Err(ReadError::Entity {
            source: EntityError::UnsupportedSchema {
                schema_version: 2,
                ..
            },
            ..
        })
    ));
}
