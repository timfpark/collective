use std::cell::Cell;

use super::*;
use crate::filesystem::corpus::gate::observations::{field, list, text};

#[test]
fn linux_logical_io_is_not_storage_evidence() {
    assert_eq!(linux_read_bytes("rchar: 4096\nwrite_bytes: 4096\n"), None);
    assert_eq!(linux_read_bytes("rchar: 4096\nread_bytes: 0\n"), Some(0));
    assert_eq!(linux_read_bytes("read_bytes: unknown\n"), None);
}

#[test]
fn only_exact_physical_reads_followed_by_a_hot_repeat_count() {
    let pair = |after, warm| classify(4096, [Some(1), after, warm]);
    assert_eq!(pair(Some(4097), Some(4097)), Status::Verified);
    assert_eq!(pair(None, Some(4097)), Status::Unavailable);
    assert_eq!(pair(Some(4097), None), Status::Unavailable);
    for (after, warm) in [
        (1, 1),
        (0, 0),
        (4096, 4096),
        (4098, 4098),
        (4097, 4098),
        (4097, 1),
    ] {
        assert_eq!(pair(Some(after), Some(warm)), Status::Inconclusive);
    }
}

#[test]
fn one_unverified_pair_withholds_the_whole_summary_and_leaves_no_files() {
    let dir = tempfile::tempdir().unwrap();
    for uncertain in [None, Some(0), Some(4)] {
        let i = Cell::new(0u64);
        let method = Method {
            control: "test",
            counter: "test",
            before_write: |_| true,
            after_sync: |_| true,
            read_bytes: || {
                let call = i.get();
                i.set(call + 1);
                let mut bytes = call.div_ceil(3) * 4096;
                if Some(call / 3) == uncertain && call % 3 == 2 {
                    bytes += 1;
                }
                Some(bytes)
            },
        };
        let report = method.probe(dir.path(), &[5, 256], 4096, 5).unwrap();
        assert_eq!(list(&report, "evidence").unwrap().len(), 6);
        for key in ["cold_read", "warm_control"] {
            let timing = field(&report, key).unwrap();
            if uncertain.is_some() {
                assert_eq!(text(&report, "status").unwrap(), "inconclusive");
                assert_eq!(timing, &Json::Null);
            } else {
                assert_eq!(text(&report, "status").unwrap(), "verified_storage_cold");
                assert_eq!(list(timing, "samples").unwrap().len(), 5);
            }
        }
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[test]
fn failed_control_and_short_reads_cannot_leave_evidence_or_scratch() {
    let dir = tempfile::tempdir().unwrap();
    let mut method = Method {
        control: "test",
        counter: "test",
        before_write: |_| true,
        after_sync: |_| false,
        read_bytes: || Some(0),
    };
    let run = |method: &Method<_>| method.probe(dir.path(), &[17], 4096, 1);
    let unavailable = run(&method).unwrap();
    assert_eq!(text(&unavailable, "status").unwrap(), "unavailable");
    assert_eq!(field(&unavailable, "cold_read").unwrap(), &Json::Null);
    method.after_sync = |file| {
        file.set_len(0).unwrap();
        true
    };
    assert!(run(&method).is_err());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[cfg(any(
    target_os = "linux",
    all(target_os = "macos", feature = "macos-cold-io")
))]
#[test]
#[ignore = "opt-in small native I/O rehearsal; no hardware threshold"]
fn native_counter_rehearsal() {
    use nix::unistd::{SysconfVar, sysconf};
    let dir = tempfile::tempdir().unwrap();
    let page = sysconf(SysconfVar::PAGE_SIZE).unwrap().unwrap() as usize;
    for sizes in [&[4070][..], &[20_000, 32, 1 << 20, 17]] {
        let report = native().unwrap().probe(dir.path(), sizes, page, 1).unwrap();
        let evidence = field(&report, "evidence").unwrap();
        println!("{}", evidence.to_canonical_compact().unwrap());
        assert_eq!(evidence.as_array().unwrap().len(), 2);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}
