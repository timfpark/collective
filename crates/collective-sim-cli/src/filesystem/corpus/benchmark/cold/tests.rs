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
fn interleaved_page_aligned_slots_prevent_shared_pages_and_sequential_coalescing() {
    let sizes = [
        500, 1200, 20_000, 17, 65_536, 300, 8192, 4096, 128, 9999, 1, 777,
    ];
    let page = 4096;
    let (padded, slots) = slot_layout(&sizes, page).unwrap();
    let expected_padded: usize = sizes.iter().map(|s| s.next_multiple_of(page)).sum();
    assert_eq!(padded, expected_padded);
    assert_eq!(slots.len(), sizes.len());

    // Every slot starts on a distinct page boundary and preserves lookup order.
    let mut ranges: Vec<(usize, usize)> = slots
        .iter()
        .map(|slot| {
            assert_eq!(slot.file_offset % page, 0);
            (
                slot.file_offset,
                slot.file_offset + slot.len.next_multiple_of(page),
            )
        })
        .collect();
    ranges.sort_unstable();
    assert_eq!(ranges[0].0, 0);
    for pair in ranges.windows(2) {
        assert_eq!(pair[0].1, pair[1].0);
    }

    // No consecutive lookup pair in replay order is adjacent in the file.
    for pair in slots.windows(2) {
        let a_end = pair[0].file_offset + pair[0].len.next_multiple_of(page);
        let b_end = pair[1].file_offset + pair[1].len.next_multiple_of(page);
        assert_ne!(a_end, pair[1].file_offset);
        assert_ne!(b_end, pair[0].file_offset);
    }

    // Two accesses still avoid forward-sequential layout.
    let (_, two) = slot_layout(&[100, 200], page).unwrap();
    assert!(two[0].file_offset > two[1].file_offset);
    assert!(slot_layout(&[], page).is_err());
    assert!(slot_layout(&[0], page).is_err());
}

#[test]
fn cold_reads_require_at_least_expected_bytes_and_a_strict_hot_repeat() {
    let expected = 4096;
    let max_expected = max_cold_bytes(expected, 4096);
    let pair = |after, warm| classify(expected, max_expected, [Some(100), after, warm]);

    // Exact expected and bounded minor extra physical bytes with strict warm==after pass.
    assert_eq!(
        pair(Some(100 + expected), Some(100 + expected)),
        Status::Verified
    );
    assert_eq!(
        pair(Some(100 + expected + 4096), Some(100 + expected + 4096)),
        Status::Verified
    );
    assert_eq!(
        pair(Some(100 + max_expected), Some(100 + max_expected)),
        Status::Verified
    );

    // Missing counters are unavailable.
    assert_eq!(pair(None, Some(100 + expected)), Status::Unavailable);
    assert_eq!(pair(Some(100 + expected), None), Status::Unavailable);

    // Partial cold reads, regressions, gross unrelated I/O, or any warm I/O are inconclusive.
    for (after, warm) in [
        (100, 100),
        (50, 50),
        (100 + expected - 1, 100 + expected - 1),
        (100 + max_expected + 1, 100 + max_expected + 1),
        (100 + expected, 100 + expected + 1),
        (100 + expected, 100),
    ] {
        assert_eq!(pair(Some(after), Some(warm)), Status::Inconclusive);
    }
}

#[test]
fn warmup_extra_page_fault_is_recorded_without_disqualifying_clean_measurements() {
    let dir = tempfile::tempdir().unwrap();
    // Two accesses in &[5, 256] occupy two 4096-byte slots = 8192 expected bytes.
    let expected = 8192u64;
    for uncertain in [None, Some(0u64), Some(4u64)] {
        let i = Cell::new(0u64);
        let method = Method {
            control: "test",
            counter: "test",
            before_write: |_| true,
            after_sync: |_| true,
            read_bytes: || {
                let call = i.get();
                i.set(call + 1);
                let mut bytes = call.div_ceil(3) * expected;
                if Some(call / 3) == uncertain && call % 3 == 2 {
                    bytes += 4096;
                }
                Some(bytes)
            },
        };
        let report = method.probe(dir.path(), &[5, 256], 4096, 5).unwrap();
        let rows = list(&report, "evidence").unwrap();
        assert_eq!(rows.len(), 6);
        assert_eq!(
            text(&report, "access_geometry").unwrap(),
            "page_aligned_interleaved_slots_no_readahead"
        );
        for key in ["cold_read", "warm_control"] {
            let timing = field(&report, key).unwrap();
            if uncertain == Some(4) {
                assert_eq!(text(&report, "status").unwrap(), "inconclusive");
                assert_eq!(timing, &Json::Null);
            } else {
                assert_eq!(text(&report, "status").unwrap(), "verified_storage_cold");
                assert_eq!(list(timing, "samples").unwrap().len(), 5);
            }
        }
        if uncertain == Some(0) {
            assert_eq!(text(&rows[0], "status").unwrap(), "inconclusive");
            assert_eq!(text(&rows[1], "status").unwrap(), "verified_storage_cold");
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

#[cfg(all(target_os = "macos", feature = "macos-cold-io"))]
#[test]
fn macos_cold_io_bridge_verifies_storage_cold_on_apfs() {
    use nix::unistd::{SysconfVar, sysconf};

    let dir = tempfile::tempdir().unwrap();
    let page = sysconf(SysconfVar::PAGE_SIZE).unwrap().unwrap() as usize;
    let method = native().unwrap();
    method.check_counter().unwrap();
    let report = method
        .probe(dir.path(), &[4070, 20_000, 32, 65_536, 17], page, 1)
        .unwrap();
    assert_eq!(text(&report, "status").unwrap(), "verified_storage_cold");
    assert_eq!(
        list(field(&report, "cold_read").unwrap(), "samples")
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        list(field(&report, "warm_control").unwrap(), "samples")
            .unwrap()
            .len(),
        1
    );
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
        assert_eq!(text(&report, "status").unwrap(), "verified_storage_cold");
        assert_ne!(field(&report, "cold_read").unwrap(), &Json::Null);
        assert_ne!(field(&report, "warm_control").unwrap(), &Json::Null);
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}
