use super::*;
use crate::filesystem::corpus::{Edit, ready};
use collective_runtime::{ChaCha20Rng, DeterministicRng};

fn candidate(algorithm: Algorithm) -> Policy {
    Policy::new(algorithm, 65_536, 262_144, MIB).unwrap()
}

#[test]
fn v1_vectors_ignore_empty_buffers_and_splits_inside_the_rolling_window() {
    let mut bytes = vec![0; 2 * MIB + 17];
    ChaCha20Rng::from_seed_u64(205).fill_bytes(&mut bytes);
    for (algorithm, expected) in [
        (
            Algorithm::Fixed,
            vec![
                262144, 262144, 262144, 262144, 262144, 262144, 262144, 262144, 17,
            ],
        ),
        (
            Algorithm::Gear,
            vec![
                81521, 307809, 146899, 76560, 271384, 253957, 479912, 273956, 205171,
            ],
        ),
        (
            Algorithm::Rabin,
            vec![
                187080, 402070, 132796, 429801, 72975, 256556, 361675, 254216,
            ],
        ),
    ] {
        let policy = candidate(algorithm);
        let cuts = policy.scan([&bytes]);
        assert_eq!(cuts.lengths, expected);
        assert_eq!(cuts.bytes_scanned, bytes.len());
        assert_eq!(cuts.lengths.iter().sum::<usize>(), bytes.len());
        assert_eq!(policy.scan(bytes.chunks(1)), cuts);
        let split = bytes.chunks(8191).flat_map(|b| [b, &[]]);
        assert_eq!(policy.scan(split), cuts);
    }
}

#[test]
fn exact_cuts_never_emit_an_empty_tail_or_merge_a_short_remainder() {
    let repeated = vec![0x5a; 2 * MIB + 1];
    for algorithm in [Algorithm::Fixed, Algorithm::Gear, Algorithm::Rabin] {
        let policy = candidate(algorithm);
        assert!(policy.scan([&[]]).lengths.is_empty());
        let stride = if algorithm == Algorithm::Fixed {
            policy.target
        } else {
            policy.max
        };
        for boundary in [policy.min, policy.target, policy.max, 2 * policy.max] {
            for len in [boundary - 1, boundary, boundary + 1] {
                let cuts = policy.scan(repeated[..len].chunks(63));
                let expected: Vec<_> = repeated[..len].chunks(stride).map(<[u8]>::len).collect();
                assert_eq!(cuts.lengths, expected);
                assert_eq!(
                    cuts.forced_cuts,
                    if algorithm == Algorithm::Fixed {
                        0
                    } else {
                        len / MIB
                    }
                );
            }
        }
    }
    let rabin = candidate(Algorithm::Rabin);
    let zeros = vec![0; 2 * rabin.min + 1];
    assert_eq!(rabin.scan([zeros]).lengths, [rabin.min, rabin.min, 1]);
}

#[test]
fn profiles_reject_unusable_windows_masks_and_leaf_limits() {
    for (min, target, max) in [
        (63, 256, 512),
        (257, 256, 512),
        (64, 250, 512),
        (64, 512, 511),
        (64, 256, MIB + 1),
    ] {
        assert!(Policy::new(Algorithm::Gear, min, target, max).is_err());
    }
}

#[test]
fn inline_files_bypass_the_cutter_and_capacity_counts_real_parts_not_targets() {
    let policy = Policy::new(Algorithm::Rabin, 64, 256, 1024).unwrap();
    let mut w = Workload::default();
    for (id, length) in [
        ("empty", 0),
        ("inline", 4096),
        ("multipart", 4097),
        ("full", 256 * 64),
        ("over", 256 * 64 + 1),
    ] {
        w.add(id, Origin::Import(vec![(SCAN, Source::Fill(0, length))]))
            .unwrap();
    }
    w.schedule(Case::Chunks).unwrap();
    let (trial, _) = ready(evaluate(Profile::Chunks(policy), &w)).unwrap();
    let trial = trial.unwrap();
    for index in 0..2 {
        let (_, file) = scan(get(&trial, index).unwrap()).unwrap();
        assert!(file.inline_bytes().is_some());
        assert_eq!(trial[index].cuts.bytes_scanned, 0);
    }
    let (_, multipart) = scan(get(&trial, 2).unwrap()).unwrap();
    assert_eq!(multipart.parts().len(), 65);
    assert_eq!(multipart.parts().last().unwrap().length, 1);
    let (_, full) = scan(get(&trial, 3).unwrap()).unwrap();
    assert_eq!(full.parts().len(), 256);
    assert!(trial[4].graph.as_ref().err() == Some(&Limit::parts(SCAN, 257)));
}

#[test]
fn equal_cids_at_shifted_offsets_are_not_an_aligned_suffix() {
    let policy = Policy::new(Algorithm::Fixed, 64, 256, 1024).unwrap();
    let mut w = Workload::default();
    let base = w
        .add(
            "base",
            Origin::Import(vec![(SCAN, Source::Text(PATCH, 128))]),
        )
        .unwrap();
    let insert = |copies| {
        Origin::Change(
            base,
            Edit::Splice {
                path: SCAN,
                offset: 256,
                remove: 0,
                insert: PATCH,
                copies,
            },
        )
    };
    w.add("shifted", insert(1)).unwrap();
    w.add("aligned", insert(4)).unwrap();
    w.schedule(Case::Chunks).unwrap();
    let (trial, report) = ready(evaluate(Profile::Chunks(policy), &w)).unwrap();
    assert!(trial.is_some());
    let rows = report.json.as_object().unwrap()["checkpoints"]
        .as_array()
        .unwrap();
    let shifted = rows[1].as_object().unwrap();
    assert_eq!(
        shifted["delta"].as_object().unwrap()["retained_bytes"],
        Json::uint(8192)
    );
    let suffix = shifted["suffix"].as_object().unwrap();
    assert_eq!(suffix["bytes_until_resync"], Json::Null);
    assert_eq!(suffix["reused_bytes"], Json::uint(0));
    let aligned = rows[2].as_object().unwrap();
    assert_eq!(aligned["new_unique_data_objects"], Json::uint(0));
    let suffix = aligned["suffix"].as_object().unwrap();
    assert_eq!(suffix["bytes_until_resync"], Json::uint(0));
    assert_eq!(suffix["reused_bytes"], Json::uint(8192 - 256));
}

#[test]
fn correct_bytes_with_different_cuts_are_comparison_only() {
    let policy = Policy::new(Algorithm::Gear, 64, 1024, 4096).unwrap();
    let mut w = Workload::default();
    let base = w
        .add("base", Origin::Import(vec![(SCAN, Source::Binary(65536))]))
        .unwrap();
    let change = w
        .add("insert", Origin::Change(base, splice(SCAN, 64, 0, PATCH)))
        .unwrap();
    w.add("undo", Origin::Change(change, splice(SCAN, 64, 64, "")))
        .unwrap();
    w.schedule(Case::Chunks).unwrap();
    let profile = Profile::Chunks(policy);
    let mut trial = ready(run(profile, &w)).unwrap();
    assert!(ready(judge(profile, &w, &trial)).unwrap().passed);

    // Simulate an editor publishing a single part under the original policy.
    let other = Profile::Flat
        .import(w.checkpoints[change].image.entries())
        .unwrap();
    trial[change].graph =
        Ok(Graph::reachable(Profile::Chunks(policy), other.root, other.objects).unwrap());
    let report = ready(judge(profile, &w, &trial)).unwrap();
    assert!(!report.passed);
    assert_eq!(
        report.json.as_object().unwrap()["eligible"],
        Json::Bool(false)
    );
    assert!(
        report
            .summary
            .contains("first difference at scan.bin part[0]")
    );
}
