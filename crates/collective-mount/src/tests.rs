//! Driver-free calls, including a kernel cache and a stalled object source.

use std::collections::BTreeMap;
use std::thread;
use std::time::{Duration, Instant};

use collective_fs::draft::directory::EntryKind::{Directory, File};
use collective_fs::draft::file::MAX_DATA_BYTES;
use collective_fs::draft::snapshot::{SnapshotEntry, SnapshotLimits, build_snapshot};

use super::*;
use benchmark::{Answer, Fault, MatchedReader, Query};

const UID: u32 = 123;
const PART: usize = MAX_DATA_BYTES;

fn snapshot(files: &[(&str, &[u8])]) -> Snapshot {
    let entries: Vec<_> = files
        .iter()
        .map(|&(path, bytes)| SnapshotEntry::File { path, bytes })
        .collect();
    let limits = SnapshotLimits {
        max_entries: 5000,
        max_content_bytes: 32 << 20,
    };
    Snapshot::verify(build_snapshot(&entries, limits, DRAFT).unwrap()).unwrap()
}

fn page(bytes: &[u8]) -> Snapshot {
    snapshot(&[("page", bytes)])
}

fn view(source: Snapshot) -> View {
    View::new(UID, vec![("web", source)], Limits::default()).unwrap()
}

fn call(view: &View, op: Operation<'_>) -> Result<Reply> {
    view.dispatch(UID, 1, op, |reply| reply)
}

fn attr(reply: Reply) -> Attributes {
    let Reply::Attributes(attr) = reply else {
        panic!("not attributes")
    };
    attr
}

fn lookup(view: &View, parent: u64, name: &str) -> Result<u64> {
    call(
        view,
        Operation::Lookup {
            parent,
            name: name.as_bytes(),
        },
    )
    .map(|r| attr(r).node)
}

fn open(view: &View, node: u64, kind: EntryKind) -> Result<u64> {
    let Reply::Opened(fh) = call(
        view,
        Operation::Open {
            node,
            kind,
            writing: false,
        },
    )?
    else {
        panic!("not an open handle")
    };
    Ok(fh)
}

fn file(view: &View, alias: &str) -> (u64, u64) {
    let root = lookup(view, ROOT, alias).unwrap();
    let node = lookup(view, root, "page").unwrap();
    (node, open(view, node, File).unwrap())
}

fn read(view: &View, (node, handle): (u64, u64), offset: u64, count: u32) -> Result<Vec<u8>> {
    let Reply::Bytes(bytes) = call(
        view,
        Operation::Read {
            node,
            handle,
            offset,
            count,
        },
    )?
    else {
        panic!("not file bytes")
    };
    Ok(bytes)
}

fn list(
    view: &View,
    node: u64,
    handle: u64,
    position: u64,
    capacity: usize,
) -> Result<Vec<(String, EntryKind, u64)>> {
    let Reply::Directory(list) = call(
        view,
        Operation::List {
            node,
            handle,
            position,
        },
    )?
    else {
        panic!("not a directory")
    };
    let mut entries = vec![];
    list.fill(|name, kind, cookie| {
        if entries.len() == capacity {
            return false;
        }
        entries.push((name.to_owned(), kind, cookie));
        true
    })?;
    Ok(entries)
}

#[test]
fn enumeration_resumes_only_in_the_original_list_and_never_hydrates_children() {
    let blog = snapshot(&[
        ("photos/empty", b""),
        ("photos/post", b"Hello\n"),
        ("other", b"no"),
    ]);
    let view = View::new(
        UID,
        vec![("web", blog), ("photos", page(b"Hello\n"))],
        Limits::default(),
    )
    .unwrap();
    let top = open(&view, ROOT, Directory).unwrap();
    let names = list(&view, ROOT, top, 0, 8).unwrap();
    assert_eq!((&*names[0].0, &*names[1].0), ("photos", "web"));
    assert_eq!(lookup(&view, ROOT, "WEB"), Err(Error::NotJoined));
    assert_eq!(view.status().counters.cache_hits, 0);
    let web = lookup(&view, ROOT, "web").unwrap();
    let photos = lookup(&view, web, "photos").unwrap();
    let dir = open(&view, photos, Directory).unwrap();
    assert_eq!(list(&view, photos, dir, 0, 0), Err(Error::Invalid));
    let first = list(&view, photos, dir, 0, 1).unwrap();
    assert_eq!((&*first[0].0, first[0].1), ("empty", File));
    assert_eq!(list(&view, photos, dir, names[0].2, 1), Err(Error::Invalid));
    let tail = list(&view, photos, dir, first[0].2, 1).unwrap();
    assert_eq!(&*tail[0].0, "post");
    assert!(list(&view, photos, dir, tail[0].2, 1).unwrap().is_empty());
    assert_eq!(
        list(&view, photos, dir, tail[0].2 + 1, 1),
        Err(Error::Invalid)
    );
    assert_eq!(lookup(&view, photos, "page"), Err(Error::Absent));
    assert_eq!(view.status().counters.source_requests, 1);
    let empty = lookup(&view, photos, "empty").unwrap();
    assert_eq!(
        read(&view, (empty, open(&view, empty, File).unwrap()), 0, 1).unwrap(),
        b""
    );
    let post = lookup(&view, photos, "post").unwrap();
    assert_eq!(open(&view, post, Directory), Err(Error::NotDirectory));
    assert_eq!(open(&view, photos, File), Err(Error::IsDirectory));
    assert_eq!(lookup(&view, post, "child"), Err(Error::NotDirectory));
    let fd = (post, open(&view, post, File).unwrap());
    assert_eq!(read(&view, fd, 0, 64).unwrap(), b"Hello\n");
    assert_eq!(read(&view, fd, 1, 3).unwrap(), b"ell");
    let other = file(&view, "photos");
    assert_ne!(other.0, post);
    assert_eq!(read(&view, (post, other.1), 0, 4), Err(Error::Stale));
    assert_eq!(view.status().counters.source_requests, 3);
    view.change(Change::Leave("web"), |_| Ok(())).unwrap();
    assert_eq!(read(&view, fd, 0, 1), Err(Error::Stale));
    assert_eq!(read(&view, other, 0, 6).unwrap(), b"Hello\n");
    assert_eq!(list(&view, ROOT, top, 0, 8), Err(Error::Stale));
}

#[test]
fn only_exact_safe_components_below_distinct_fixed_joins() {
    fn attach(joins: Vec<(&str, Snapshot)>) -> Result<View> {
        View::new(UID, joins, Limits::default())
    }
    assert!(attach(vec![]).is_err());
    assert!(attach(vec![("A", page(b"a")), ("a", page(b"b"))]).is_err());
    assert!(attach(vec![("a", page(b"a")), ("b", page(b"a"))]).is_err());
    for bad in [
        "",
        ".",
        "..",
        "_abc",
        "con",
        "A.1",
        "a/b",
        "a b",
        &"x".repeat(33),
    ] {
        assert!(attach(vec![(bad, page(b"x"))]).is_err());
    }
    let aliases: Vec<_> = (0..9).map(|n| format!("{n:032}")).collect();
    let joins = |n| {
        aliases[..n]
            .iter()
            .enumerate()
            .map(|(i, a)| (a.as_str(), page(&[i as u8])))
            .collect()
    };
    assert!(attach(joins(8)).is_ok());
    assert!(attach(joins(9)).is_err());
    let view = view(page(b"yes"));
    let web = lookup(&view, ROOT, "web").unwrap();
    for name in [
        "", ".", "..", "/etc", "a/b", "a\\b", "C:", "x\0", "x\n", "CoM1.dat", "é",
    ] {
        assert_eq!(lookup(&view, web, name), Err(Error::Invalid));
    }
    assert_eq!(
        call(
            &view,
            Operation::Lookup {
                parent: web,
                name: &[0xff]
            }
        )
        .unwrap_err(),
        Error::Invalid
    );
    assert_eq!(lookup(&view, web, &"a".repeat(256)), Err(Error::TooLong));
    assert_eq!(lookup(&view, web, "Page"), Err(Error::Absent));
    assert_eq!(view.status().counters.source_requests, 0);
    for op in [
        Operation::Attr {
            node: ROOT,
            handle: None,
        },
        Operation::Lookup {
            parent: web,
            name: b"page",
        },
        Operation::Mutation,
    ] {
        assert_eq!(view.dispatch(0, 8, op, |r| r.unwrap_err()), Error::Denied);
    }
    assert_eq!(
        call(&view, Operation::Mutation).unwrap_err(),
        Error::ReadOnly
    );
    assert_eq!(
        call(&view, Operation::Unsupported).unwrap_err(),
        Error::Unsupported
    );
}

#[test]
fn directory_and_accumulated_path_limits_are_inclusive() {
    let mut components = vec!["x".repeat(255); 15];
    components.push("y".repeat(254));
    components.push("z".to_owned());
    let path = components.join("/");
    assert_eq!(path.len(), 4096);
    let deep = vec!["d"; 64].join("/");
    let entries = [
        SnapshotEntry::Directory { path: &path },
        SnapshotEntry::Directory { path: &deep },
    ];
    let source = build_snapshot(
        &entries,
        SnapshotLimits {
            max_entries: 81,
            max_content_bytes: 0,
        },
        DRAFT,
    )
    .unwrap();
    let view = view(Snapshot::verify(source).unwrap());
    let root = lookup(&view, ROOT, "web").unwrap();
    for path in [&path, &deep] {
        let end = path
            .split('/')
            .fold(root, |parent, name| lookup(&view, parent, name).unwrap());
        assert_eq!(lookup(&view, end, "a"), Err(Error::TooLong));
    }
}

#[test]
fn stat_verifies_the_file_only_and_ranges_check_the_whole_intersection() {
    let bytes: Vec<_> = (0..2 * PART + 17).map(|i| (i % 251) as u8).collect();
    let view = view(page(&bytes));
    let fd = file(&view, "web");
    let attrs = attr(
        call(
            &view,
            Operation::Attr {
                node: fd.0,
                handle: Some(fd.1),
            },
        )
        .unwrap(),
    );
    assert_eq!((attrs.size, attrs.kind), (bytes.len() as u64, File));
    for (offset, count, error) in [
        (u64::MAX, 1, Error::Invalid),
        (i64::MAX as u64, 1, Error::Overflow),
        (0, MAX_READ + 1, Error::Invalid),
    ] {
        assert_eq!(read(&view, fd, offset, count), Err(error));
    }
    for (offset, count) in [(1, 0), (bytes.len(), 32), (bytes.len() + 1, 1)] {
        assert!(read(&view, fd, offset as u64, count).unwrap().is_empty());
    }
    assert_eq!(view.status().counters.source_requests, 1);
    for (offset, count) in [
        (2 * PART, MAX_READ),
        (PART - 1, 2),
        (13, MAX_READ),
        (PART + 29, 11),
    ] {
        let end = bytes.len().min(offset + count as usize);
        assert_eq!(
            read(&view, fd, offset as u64, count).unwrap(),
            &bytes[offset..end]
        );
    }
    let stats = view.status().counters;
    assert_eq!(stats.source_requests, 4);
    assert_eq!(stats.request_bytes, 4 * 36);
    assert!(stats.reply_bytes > bytes.len() as u64);
    view.source(false, false);
    assert_eq!(
        read(&view, fd, PART as u64, 2).unwrap(),
        &bytes[PART..PART + 2]
    );
    assert_eq!(view.status().counters.source_requests, 4);
}

#[test]
fn a_bad_second_part_releases_no_first_part_or_cache_claim() {
    let mut bytes = vec![42; PART];
    bytes.extend_from_slice(b"short tail");
    let mut source = page(&bytes);
    let raw = source
        .objects
        .values_mut()
        .find(|raw| raw.ends_with(b"short tail"))
        .unwrap();
    // Outside the two-byte read, but inside the second part.
    *raw.last_mut().unwrap() ^= 1;
    let view = view(source);
    let fd = file(&view, "web");
    let before = view.status();
    assert_eq!(read(&view, fd, PART as u64 - 1, 2), Err(Error::Corrupt));
    let after = view.status();
    assert_eq!(after.cache_bytes, before.cache_bytes);
    assert_eq!(after.counters.delivered_bytes, 0);
    assert_eq!(
        after.counters.source_requests,
        before.counters.source_requests + 2
    );
    assert_eq!(after.last_failure.unwrap().2, Error::Corrupt);
    view.source(false, false);
    assert_eq!(read(&view, fd, 0, 3), Err(Error::Unavailable));
    assert_eq!(
        view.status().counters.source_requests,
        after.counters.source_requests + 1
    );
}

#[test]
fn trial_faults_match_on_the_reader_and_adapter_without_polluting_the_source() {
    let mut data = vec![7; PART];
    data.extend_from_slice(b"tail");
    let source = page(&data);
    let tail = source
        .objects
        .iter()
        .find(|(_, b)| b.ends_with(b"tail"))
        .unwrap()
        .0
        .clone();
    let limits = Limits {
        cold: true,
        read_ahead: false,
        ..Limits::default()
    };
    for (fault, result) in [
        (Fault::Missing(tail.clone()), Err(Error::Unavailable)),
        (Fault::Corrupt(tail.clone()), Err(Error::Corrupt)),
        (Fault::DropOnce(tail.clone()), Ok(vec![7, b't'])),
    ] {
        let mut reader = MatchedReader::new(page(&data), limits, Some(fault.clone())).unwrap();
        let view = View::trial(UID, vec![("web", page(&data))], limits, Some(fault), true).unwrap();
        assert_eq!(reader.status().counters.evictions, 1);
        assert_eq!(view.status().cache_bytes, 0);
        let fd = file(&view, "web");
        let offset = PART as u64 - 1;
        let range = || Query::Range(offset..offset + 2);
        assert_eq!(
            reader.query("page", range(), || {}),
            result.clone().map(Answer::Bytes)
        );
        assert_eq!(read(&view, fd, offset, 2), result);
        let (a, b) = (reader.status(), view.status());
        assert_eq!(a.requested, b.requested);
        assert_eq!(a.counters.reply_bytes, b.counters.reply_bytes);
        for status in [a, b] {
            let count = 4 + u64::from(result.is_ok());
            assert_eq!(status.counters.request_bytes, count * 36);
            assert_eq!(status.counters.source_requests, count);
            assert_eq!(status.counters.retries, u64::from(result.is_ok()));
            assert_eq!(status.counters.source_failures, 1);
            assert_eq!(status.resident.contains(&tail), result.is_ok());
            assert_eq!(
                status.counters.delivered_bytes,
                if result.is_ok() { 2 } else { 0 }
            );
        }
        if result.is_ok() {
            reader.query("page", range(), || {}).unwrap();
            read(&view, fd, offset, 2).unwrap();
            assert_eq!(reader.status().counters.source_requests, 5);
            assert_eq!(view.status().counters.source_requests, 5);
        }
    }
}

#[test]
fn trial_drop_cannot_bypass_the_budget_or_offline_mode() {
    for offline in [false, true] {
        let source = page(b"post");
        let fault = Fault::DropOnce(source.root().clone());
        let limits = Limits {
            offline,
            cold: true,
            wire_bytes_per_second: 36,
            ..Limits::default()
        };
        let mut reader = MatchedReader::new(source, limits, Some(fault)).unwrap();
        let error = reader.query("page", Query::Read, || {}).unwrap_err();
        assert_eq!(
            error,
            if offline {
                Error::Unavailable
            } else {
                Error::Busy
            }
        );
        let status = reader.status();
        assert_eq!(status.cache_bytes, 0);
        assert_eq!(status.counters.request_bytes, if offline { 0 } else { 36 });
        assert_eq!(status.counters.retries, 0);
    }
}

#[test]
fn a_withheld_parent_is_never_a_miss_and_background_costs_are_in_the_totals() {
    let source = page(b"present");
    let fault = Fault::Missing(source.root().clone());
    let limits = Limits {
        cold: true,
        ..Limits::default()
    };
    let mut reader = MatchedReader::new(page(b"present"), limits, Some(fault.clone())).unwrap();
    assert_eq!(
        reader.query("absent", Query::Lookup, || {}),
        Err(Error::Unavailable)
    );
    let view = View::trial(UID, vec![("web", source)], limits, Some(fault), true).unwrap();
    let result = view.dispatch_from(
        UID,
        1,
        true,
        Operation::Lookup {
            parent: ROOT,
            name: b"web",
        },
        |r| r,
    );
    assert_eq!(result.unwrap_err(), Error::Unavailable);
    let status = view.status();
    assert_eq!(status.requested, reader.status().requested);
    assert_eq!(status.counters.source_requests, 1);
    assert_eq!(status.counters.background_source_requests, 1);
    assert_eq!(
        status.counters.background_wire_bytes,
        status.counters.request_bytes
    );
    assert!(status.resident.is_empty() && reader.status().resident.is_empty());
}

#[test]
fn disconnected_and_offline_misses_are_not_proof_of_absence() {
    for cold in [false, true] {
        let limits = Limits {
            offline: true,
            cold,
            ..Limits::default()
        };
        let view = View::new(UID, vec![("web", page(b"ok"))], limits).unwrap();
        let root = lookup(&view, ROOT, "web");
        if cold {
            assert_eq!(root, Err(Error::Unavailable));
        } else {
            let root = root.unwrap();
            assert_eq!(lookup(&view, root, "missing"), Err(Error::Absent));
            assert_eq!(lookup(&view, root, "page"), Err(Error::Unavailable));
        }
        assert_eq!(view.status().counters.source_requests, 0);
    }
    let view = view(page(b"ok"));
    let web = lookup(&view, ROOT, "web").unwrap();
    view.source(false, false);
    assert_eq!(lookup(&view, web, "page"), Err(Error::Unavailable));
    assert_eq!(view.status().counters.reply_bytes, 0);
    view.source(true, false);
    let fd = file(&view, "web");
    assert_eq!(read(&view, fd, 0, 2).unwrap(), b"ok");
}

#[test]
fn a_listed_child_requires_its_own_matching_proof() {
    use collective_fs::draft::directory::{Directory as Checked, DirectoryEntry};
    use collective_fs::draft::encode_entity;
    use collective_object::{CompressionCodec, ObjectRef, WriteEncryption};

    let mut missing = page(b"missing");
    missing.objects.retain(|cid, _| cid == &missing.root);
    let unavailable = view(missing);
    let root = lookup(&unavailable, ROOT, "web").unwrap();
    assert_eq!(lookup(&unavailable, root, "page"), Err(Error::Unavailable));
    assert_eq!(lookup(&unavailable, root, "other"), Err(Error::Absent));

    let mut wrong = page(b"file");
    let child = wrong
        .objects
        .keys()
        .find(|cid| **cid != wrong.root)
        .unwrap();
    let directory = Checked::new(vec![DirectoryEntry {
        name: "page".into(),
        kind: Directory,
        child: ObjectRef::public(child.clone()),
    }])
    .unwrap();
    let (root, raw) = encode_entity(
        &directory,
        CompressionCodec::NONE,
        WriteEncryption::None,
        DRAFT,
    )
    .unwrap()
    .into_parts();
    wrong.root = root.clone();
    wrong.objects.insert(root, raw.into_boxed_slice());
    let bad = view(wrong);
    let root = lookup(&bad, ROOT, "web").unwrap();
    let before = bad.status();
    assert_eq!(lookup(&bad, root, "page"), Err(Error::Malformed));
    assert_eq!(bad.status().nodes, before.nodes);
    assert_eq!(bad.status().cache_bytes, before.cache_bytes);
}

#[test]
fn indexer_limits_include_misses_and_prefetch_and_keep_control_available() {
    let limits = Limits {
        requests_per_second: 2,
        ..Limits::default()
    };
    let view = View::new(UID, vec![("web", page(b"one"))], limits).unwrap();
    let top = open(&view, ROOT, Directory).unwrap();
    assert_eq!(lookup(&view, ROOT, "absent"), Err(Error::NotJoined));
    assert_eq!(lookup(&view, ROOT, "web"), Err(Error::Busy));
    view.release(ROOT, top).unwrap();
    assert_eq!(view.status().handles, 0);

    for read_ahead in [true, false] {
        let limits = Limits {
            read_ahead,
            prefetch_bytes_per_second: 1,
            ..Limits::default()
        };
        assert_eq!(
            limits.max_readahead(u32::MAX),
            if read_ahead { PART as u32 } else { 0 }
        );
        assert_eq!(
            limits.max_readahead(150_000),
            if read_ahead { MAX_READ } else { 0 }
        );
        let view = View::new(UID, vec![("web", page(&[3; 8192]))], limits).unwrap();
        let fd = file(&view, "web");
        if read_ahead {
            assert_eq!(read(&view, fd, 0, 1), Err(Error::Busy));
            assert_eq!(view.status().counters.source_requests, 1);
        } else {
            assert_eq!(read(&view, fd, 0, 1), Ok(vec![3]));
            assert_eq!(view.status().counters.prefetch_charged, 0);
        }
    }
    let limits = Limits {
        wire_bytes_per_second: 36,
        ..Limits::default()
    };
    let view = View::new(UID, vec![("web", page(b"one"))], limits).unwrap();
    view.source(false, false);
    let root = lookup(&view, ROOT, "web").unwrap();
    assert_eq!(lookup(&view, root, "page"), Err(Error::Unavailable));
    assert_eq!(lookup(&view, root, "page"), Err(Error::Busy));
    assert_eq!(view.status().counters.request_bytes, 36);
}

#[test]
fn handles_and_lookup_references_drain_without_recycling() {
    let view = view(page(b"old"));
    let node = lookup(&view, ROOT, "web").unwrap();
    assert_eq!(lookup(&view, ROOT, "web"), Ok(node));
    let handles: Vec<_> = (0..64)
        .map(|_| open(&view, node, Directory).unwrap())
        .collect();
    assert_eq!(open(&view, node, Directory), Err(Error::Busy));
    view.forget(node, 2);
    for handle in handles {
        view.release(node, handle).unwrap();
    }
    assert_eq!(view.status().nodes, 1);
    assert_eq!(open(&view, node, Directory), Err(Error::Stale));
    let next = lookup(&view, ROOT, "web").unwrap();
    assert_ne!(next, node);
    assert_eq!(
        view.release(node, open(&view, next, Directory).unwrap()),
        Err(Error::Stale)
    );
}

#[test]
fn node_pressure_rejects_before_fetch_and_forget_frees_capacity() {
    let paths: Vec<_> = (0..4096)
        .map(|n| format!("d{}/p{}", n / 64, n % 64))
        .collect();
    let files: Vec<_> = paths
        .iter()
        .map(|p| (p.as_str(), b"x".as_slice()))
        .collect();
    let view = view(snapshot(&files));
    let root = lookup(&view, ROOT, "web").unwrap();
    let mut last = root;
    for group in 0..64 {
        // Separate groups model separate indexer bursts.
        view.lock().window = source::Window::new(Instant::now());
        let dir = lookup(&view, root, &format!("d{group}")).unwrap();
        for i in 0..64 {
            let name = format!("p{i}");
            if view.status().nodes == 4096 {
                let before = view.status().counters.source_requests;
                assert_eq!(lookup(&view, dir, &name), Err(Error::Busy));
                assert_eq!(view.status().counters.source_requests, before);
                view.forget(last, 1);
                assert_ne!(lookup(&view, dir, &name).unwrap(), last);
                return;
            }
            last = lookup(&view, dir, &name).unwrap();
        }
    }
    panic!("did not hit the live node cap")
}

#[test]
fn retained_metadata_reserves_before_publication_even_at_one_byte_over() {
    let view = view(snapshot(&[("a", b"a"), ("b", b"b"), ("c", b"c")]));
    let root = lookup(&view, ROOT, "web").unwrap();
    let start = view.status().bookkeeping;
    let a = lookup(&view, root, "a").unwrap();
    let cost = view.status().bookkeeping - start;
    // Model other live nodes using the rest of the 8 MiB reservation.
    view.lock().bookkeeping = (8 << 20) - cost;
    lookup(&view, root, "b").unwrap();
    assert_eq!(view.status().bookkeeping, 8 << 20);
    view.forget(a, 1);
    view.lock().bookkeeping += 1;
    let before = view.status();
    assert_eq!(lookup(&view, root, "c"), Err(Error::Busy));
    assert_eq!(view.status().cache_bytes, before.cache_bytes);
    assert_eq!(view.status().nodes, before.nodes);
}

#[test]
fn data_eviction_cannot_retarget_an_old_open_file() {
    let bytes: Vec<_> = (0..17u8)
        .flat_map(|n| std::iter::repeat_n(n, PART))
        .collect();
    let view = view(page(&bytes));
    let old = file(&view, "web");
    for i in 0..17 {
        if i == 10 {
            view.lock().window = source::Window::new(Instant::now());
        }
        assert_eq!(read(&view, old, (i * PART) as u64, 1), Ok(vec![i as u8]));
    }
    assert!(view.status().counters.evictions > 0);
    assert!(view.status().counters.peak_cache <= 16 << 20);
    view.change(Change::Switch("web", page(b"new")), |_| Ok(()))
        .unwrap();
    let current = file(&view, "web");
    view.source(false, false);
    assert_eq!(read(&view, current, 0, 1).unwrap(), b"n");
    assert_eq!(read(&view, old, 0, 1), Err(Error::Unavailable));
    assert_eq!(read(&view, old, (16 * PART) as u64, 1), Ok(vec![16]));
}

#[derive(Default)]
struct Kernel {
    pages: BTreeMap<u64, Vec<u8>>,
    events: Vec<Invalidation>,
}

impl Kernel {
    fn map(&mut self, view: &View, node: u64, writable_shared: bool) -> Result<u64> {
        let Reply::Opened(handle) = call(
            view,
            Operation::Open {
                node,
                kind: File,
                writing: writable_shared,
            },
        )?
        else {
            panic!("expected mapped handle")
        };
        let bytes = read(view, (node, handle), 0, 4096).inspect_err(|_| {
            view.release(node, handle).unwrap();
        })?;
        self.pages.insert(node, bytes);
        Ok(handle)
    }

    fn change(&mut self, view: &View, change: Change<'_>) -> Result<()> {
        view.change(change, |event| {
            if let Invalidation::Inode(id) = event {
                self.pages.remove(&id);
            }
            self.events.push(event);
            Ok(())
        })
    }
}

#[test]
fn only_proven_negatives_and_complete_verified_pages_reach_the_kernel_double() {
    let mut source = page(&[7; 8192]);
    let raw = source
        .objects
        .values_mut()
        .find(|raw| raw.len() > 8192)
        .unwrap();
    raw[8192] ^= 1;
    let view = view(source);
    let root = lookup(&view, ROOT, "web").unwrap();
    let node = lookup(&view, root, "page").unwrap();
    let mut kernel = Kernel::default();
    view.source(false, false);
    assert_eq!(kernel.map(&view, node, false), Err(Error::Unavailable));
    view.source(true, false);
    assert_eq!(kernel.map(&view, node, false), Err(Error::Corrupt));
    assert!(kernel.pages.is_empty());
    assert_eq!(view.status().handles, 0);
    assert_eq!(lookup(&view, root, "absent"), Err(Error::Absent));
    kernel
        .change(&view, Change::Switch("web", page(b"fresh")))
        .unwrap();
    assert!(
        kernel
            .events
            .contains(&Invalidation::Entry(root, "absent".into()))
    );
}

#[test]
fn cached_pages_and_names_are_invalidated_but_open_handles_never_change_roots() {
    let view = view(page(b"old"));
    let mut kernel = Kernel::default();
    let top = open(&view, ROOT, Directory).unwrap();
    let root = lookup(&view, ROOT, "web").unwrap();
    let dir = open(&view, root, Directory).unwrap();
    let node = lookup(&view, root, "page").unwrap();
    assert_eq!(kernel.map(&view, node, true), Err(Error::ReadOnly));
    let mapped = kernel.map(&view, node, false).unwrap();
    assert_eq!(kernel.pages[&node], b"old");
    kernel.change(&view, Change::Rename("web", "new")).unwrap();
    assert_eq!(list(&view, ROOT, top, 0, 1), Err(Error::Stale));
    for name in ["web", "new"] {
        assert!(
            kernel
                .events
                .contains(&Invalidation::Entry(ROOT, name.into()))
        );
    }
    assert_eq!(lookup(&view, ROOT, "web"), Err(Error::NotJoined));
    assert_eq!(lookup(&view, ROOT, "new"), Ok(root));
    assert_eq!(read(&view, (node, mapped), 0, 4).unwrap(), b"old");
    kernel.map(&view, node, false).unwrap();
    kernel.events.clear();
    kernel
        .change(&view, Change::Switch("new", page(b"after")))
        .unwrap();
    assert!(kernel.pages.is_empty());
    assert!(kernel.events.contains(&Invalidation::Inode(root)));
    assert!(
        kernel
            .events
            .contains(&Invalidation::Entry(root, "page".into()))
    );
    assert_eq!(open(&view, node, File), Err(Error::Stale));
    assert_eq!(lookup(&view, root, "page"), Err(Error::Stale));
    assert_eq!(list(&view, root, dir, 0, 5).unwrap()[0].0, "page");
    let next = file(&view, "new");
    assert_ne!(next.0, node);
    assert_eq!(read(&view, next, 0, 8).unwrap(), b"after");
    assert_eq!(read(&view, (node, mapped), 0, 8).unwrap(), b"old");
    kernel.map(&view, next.0, false).unwrap();
    kernel.change(&view, Change::Leave("new")).unwrap();
    assert!(kernel.pages.is_empty());
    assert_eq!(read(&view, (node, mapped), 0, 1), Err(Error::Stale));
    assert!(!view.status().attached);
    assert_eq!(view.status().handles, 0);
}

fn blocked(view: &View, fd: (u64, u64), id: u64) -> Result<Reply> {
    view.dispatch(
        UID,
        id,
        Operation::Read {
            node: fd.0,
            handle: fd.1,
            offset: 0,
            count: 1,
        },
        |r| r,
    )
}

fn wait_for_fetches(view: &View, count: u64) {
    let (state, _) = view
        .wake
        .wait_timeout_while(view.lock(), Duration::from_secs(2), |s| {
            s.counters.source_requests < count
        })
        .unwrap();
    assert_eq!(state.counters.source_requests, count);
}

#[test]
fn deadline_after_a_wait_discards_the_reply_and_releases_capacity() {
    let view = View::new(
        UID,
        vec![("web", page(&[1; 8192]))],
        Limits {
            concurrency: 1,
            ..Limits::default()
        },
    )
    .unwrap();
    let fd = file(&view, "web");
    let before = view.status();
    view.source(true, true);
    thread::scope(|s| {
        let job = s.spawn(|| blocked(&view, fd, 9));
        wait_for_fetches(&view, before.counters.source_requests + 1);
        assert_eq!(blocked(&view, fd, 10).unwrap_err(), Error::Busy);
        view.lock().active.get_mut(&9).unwrap().deadline = Instant::now() - Duration::from_secs(1);
        view.source(true, false);
        assert_eq!(job.join().unwrap().unwrap_err(), Error::TimedOut);
    });
    let after = view.status();
    assert_eq!((after.active, after.cache_bytes), (0, before.cache_bytes));
    assert_eq!(after.counters.delivered_bytes, 0);
    assert_eq!(read(&view, fd, 0, 1), Ok(vec![1]));
}

#[test]
fn interrupt_cancels_just_one_of_two_parallel_reads_and_never_commits_late_bytes() {
    let view = view(page(&[7; 8192]));
    let fd = file(&view, "web");
    let before = view.status();
    view.source(true, true);
    thread::scope(|s| {
        let first = s.spawn(|| blocked(&view, fd, 2));
        let second = s.spawn(|| blocked(&view, fd, 3));
        wait_for_fetches(&view, before.counters.source_requests + 2);
        assert_eq!(blocked(&view, fd, 4).unwrap_err(), Error::Busy);
        assert!(view.interrupt(2));
        assert_eq!(first.join().unwrap().unwrap_err(), Error::Interrupted);
        assert!(!view.interrupt(2));
        assert_eq!(view.status().cache_bytes, before.cache_bytes);
        assert_eq!(view.status().active, 1);
        view.source(true, false);
        assert!(matches!(second.join().unwrap(), Ok(Reply::Bytes(bytes)) if bytes == [7]));
    });
    assert_eq!(view.status().counters.delivered_bytes, 1);
    assert_eq!(view.status().active, 0);
    assert!(view.status().cache_bytes > before.cache_bytes);
}

#[test]
fn leave_drains_before_name_reuse_and_a_survivor_can_still_read() {
    let view = View::new(
        UID,
        vec![("web", page(&[2; 8192])), ("other", page(b"ok"))],
        Limits::default(),
    )
    .unwrap();
    let old = file(&view, "web");
    let survivor = file(&view, "other");
    let before = view.status();
    view.source(true, true);
    thread::scope(|s| {
        let job = s.spawn(|| blocked(&view, old, 9));
        wait_for_fetches(&view, before.counters.source_requests + 1);
        view.change(Change::Leave("web"), |_| Ok(())).unwrap();
        assert_eq!(view.status().active, 0);
        let cache = view.status().cache_bytes;
        view.change(Change::Rename("other", "web"), |_| Ok(()))
            .unwrap();
        view.source(true, false);
        assert_eq!(job.join().unwrap().unwrap_err(), Error::Stale);
        assert_eq!(view.status().cache_bytes, cache);
        assert_eq!(view.status().counters.delivered_bytes, 0);
    });
    assert_eq!(read(&view, old, 0, 3), Err(Error::Stale));
    view.release(old.0, old.1).unwrap();
    assert_eq!(read(&view, survivor, 0, 3).unwrap(), b"ok");
    assert_eq!(read(&view, file(&view, "web"), 0, 3).unwrap(), b"ok");
}

#[test]
fn a_blocked_handle_finishes_on_its_old_root_but_a_lookup_cannot_publish_after_switch() {
    let view = view(snapshot(&[("page", &[4; 8192]), ("slow", b"old")]));
    let root = lookup(&view, ROOT, "web").unwrap();
    let fd = file(&view, "web");
    let before = view.status();
    view.source(true, true);
    thread::scope(|s| {
        let old = s.spawn(|| blocked(&view, fd, 3));
        let stale = s.spawn(|| lookup(&view, root, "slow"));
        wait_for_fetches(&view, before.counters.source_requests + 2);
        view.change(Change::Switch("web", page(b"new")), |_| Ok(()))
            .unwrap();
        view.source(true, false);
        assert_eq!(stale.join().unwrap(), Err(Error::Stale));
        assert!(matches!(old.join().unwrap(), Ok(Reply::Bytes(bytes)) if bytes == [4]));
    });
    assert_eq!(read(&view, file(&view, "web"), 0, 3).unwrap(), b"new");
}

#[test]
fn unmount_and_owner_loss_drain_blocked_work_and_invalidate_the_complete_view() {
    for stop in [false, true] {
        let view = view(page(&[8; 8192]));
        let fd = file(&view, "web");
        let before = view.status();
        view.source(true, true);
        let mut kernel = Kernel::default();
        thread::scope(|s| {
            let job = s.spawn(|| blocked(&view, fd, 7));
            wait_for_fetches(&view, before.counters.source_requests + 1);
            kernel
                .change(&view, if stop { Change::Stop } else { Change::Unmount })
                .unwrap();
            view.source(true, false);
            assert_eq!(job.join().unwrap().unwrap_err(), Error::Stale);
        });
        assert!(kernel.events.contains(&Invalidation::Inode(fd.0)));
        assert!(
            kernel
                .events
                .contains(&Invalidation::Entry(ROOT, "web".into()))
        );
        let status = view.status();
        assert_eq!((status.active, status.nodes, status.handles), (0, 0, 0));
        assert_eq!(status.counters.delivered_bytes, 0);
        assert_eq!(status.joins.is_empty(), stop);
        assert_eq!(
            status.cache_bytes,
            if stop { 0 } else { before.cache_bytes }
        );
        assert_eq!(lookup(&view, ROOT, "web"), Err(Error::Stale));
    }
}

#[test]
fn failed_invalidation_closes_access_instead_of_reporting_success() {
    let view = View::new(
        UID,
        vec![("web", page(b"Hello")), ("other", page(b"bye"))],
        Limits::default(),
    )
    .unwrap();
    let fd = file(&view, "web");
    let survivor = file(&view, "other");
    let mut notified = false;
    let result = view.change(Change::Rename("web", "new"), |event| {
        notified |= event == Invalidation::Inode(survivor.0);
        if event == Invalidation::Inode(fd.0) {
            return Err(std::io::Error::other("rejected"));
        }
        Ok(())
    });
    assert_eq!(result, Err(Error::Invalidation));
    assert!(notified);
    assert_eq!(read(&view, survivor, 0, 1), Err(Error::Stale));
    assert_eq!(read(&view, fd, 0, 1), Err(Error::Stale));
}

#[test]
fn operator_trial_view_serves_over_512_source_requests_without_wedging() {
    let entries: Vec<_> = (0..256usize)
        .map(|i| {
            (
                format!("photos/coast/photo-{i:03}.jpg"),
                vec![i as u8; 5 * 1024],
            )
        })
        .collect();
    let files: Vec<_> = entries
        .iter()
        .map(|(name, bytes)| (name.as_str(), bytes.as_slice()))
        .collect();
    let view = View::trial(
        UID,
        vec![("web", page(b"Hello\n")), ("photos", snapshot(&files))],
        Limits::default(),
        None,
        false,
    )
    .unwrap();
    let photos = lookup(&view, ROOT, "photos").unwrap();
    let dir = lookup(&view, photos, "photos").unwrap();
    let coast = lookup(&view, dir, "coast").unwrap();
    for (i, (_, expected)) in entries.iter().enumerate() {
        let name = format!("photo-{i:03}.jpg");
        let node = lookup(&view, coast, &name).unwrap();
        let handle = open(&view, node, File).unwrap();
        assert_eq!(read(&view, (node, handle), 0, 5 * 1024).unwrap(), *expected);
        view.release(node, handle).unwrap();
    }
    view.change(Change::Switch("web", page(b"Updated\n")), |_| Ok(()))
        .unwrap();
    assert_eq!(read(&view, file(&view, "web"), 0, 8).unwrap(), b"Updated\n");
    let status = view.status();
    assert!(status.counters.source_requests > 512);
    assert_eq!(status.counters.busy, 0);
    assert!(status.requested.is_empty());
    assert!(!status.resident.is_empty());
}

#[test]
fn four_kib_reads_without_read_ahead_finish_eight_mib_track_while_source_rate_limit_holds() {
    let mut track = Vec::with_capacity(8 * PART + 17);
    for part in 0..8u8 {
        track.extend(std::iter::repeat_n(part.wrapping_add(1), PART));
    }
    track.extend_from_slice(&[b'!'; 17]);

    let limits = Limits {
        cold: true,
        read_ahead: false,
        ..Limits::default()
    };
    let view = View::trial(
        UID,
        vec![("web", snapshot(&[("music/track.flac", &track)]))],
        limits,
        None,
        true,
    )
    .unwrap();
    let root = lookup(&view, ROOT, "web").unwrap();
    let music = lookup(&view, root, "music").unwrap();
    let node = lookup(&view, music, "track.flac").unwrap();
    let fd = (node, open(&view, node, File).unwrap());
    let mut assembled = Vec::with_capacity(track.len());
    for offset in (0..track.len() as u64).step_by(4096) {
        assembled.extend(read(&view, fd, offset, 4096).unwrap());
    }
    assert_eq!(assembled, track);
    let status = view.status();
    assert_eq!(status.counters.reads, 2049);
    assert_eq!(status.counters.source_requests, 12);
    assert_eq!(status.counters.busy, 0);
    assert_eq!(status.counters.prefetch_charged, 0);

    let tight = Limits {
        cold: true,
        read_ahead: false,
        source_requests_per_second: 4,
        ..Limits::default()
    };
    let limited = View::trial(
        UID,
        vec![("web", snapshot(&[("music/track.flac", &track)]))],
        tight,
        None,
        true,
    )
    .unwrap();
    let root = lookup(&limited, ROOT, "web").unwrap();
    let music = lookup(&limited, root, "music").unwrap();
    let node = lookup(&limited, music, "track.flac").unwrap();
    let fd = (node, open(&limited, node, File).unwrap());
    assert_eq!(read(&limited, fd, 0, 4096).unwrap(), &track[..4096]);
    assert_eq!(read(&limited, fd, 4096, 4096).unwrap(), &track[4096..8192]);
    assert_eq!(read(&limited, fd, PART as u64, 4096), Err(Error::Busy));
}
