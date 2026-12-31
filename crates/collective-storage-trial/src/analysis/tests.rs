use super::*;
use crate::report::{Architecture, Build, Host, Safety, companion};
use crate::schedule::Candidate::*;
use crate::telemetry::{DiskBlocks, EngineCounters, LIMITS, Timings};

const MS: u64 = 1_000_000;

fn sample(phase: Phase, save_ms: u64) -> Measurement {
    let mut timings = Timings::default();
    match phase {
        Phase::Import | Phase::ReleaseGc => timings.restart_ns = Some(MS),
        Phase::Read => {
            timings.first_open_ns = Some(2 * MS);
            timings.operations_ns = vec![MS; PATHS];
        }
        Phase::Edit => timings.operations_ns = vec![save_ms * MS; EDITS],
    }
    Measurement {
        elapsed_ns: 10_000 * MS,
        cpu_ns: 100 * MS,
        peak_rss_bytes: 100 << 20,
        engine: EngineCounters {
            peak_disk_blocks: DiskBlocks {
                data: 10_000,
                ..Default::default()
            },
            peak_logical_bytes: 1 << 20,
            device_read_bytes: None,
            device_write_bytes: Some(100),
            ..Default::default()
        },
        timings,
    }
}

fn series(condition: Condition, candidate: Candidate, ms: u64) -> Series {
    let arm = |ms| Observation {
        measurement: Some(sample(condition.phase, ms)),
        failures: Vec::new(),
    };
    Series {
        condition,
        candidate,
        pairs: (1..=30)
            .map(|seed| Pair {
                seed,
                input_sha256: [seed; 32],
                protected: arm(ms),
                // Deliberately reverse the ranking in the control.
                diagnostic_control: arm(if candidate == Files { 1 } else { 40 }),
            })
            .collect(),
    }
}

fn machine(machine: u32, platform: Platform, prices: [u64; 3]) -> Machine {
    Machine {
        host: Host {
            machine,
            platform,
            architecture: Architecture::Aarch64,
            os_version: [1, 2, 3],
            cores: 8,
            ram_bytes: 16 << 30,
            ssd_bytes: 512 << 30,
            starting_free_bytes: 100 << 30,
            filesystem_block_bytes: 4096,
            mount_flags: 0,
        },
        safety: Candidate::ALL
            .map(|candidate| Safety {
                candidate,
                complete: true,
                failures: vec![],
                trials: None,
            })
            .into(),
        series: Condition::all()
            .flat_map(|c| {
                Candidate::ALL
                    .into_iter()
                    .zip(prices)
                    .map(move |(candidate, price)| {
                        series(c, candidate, if c == PRIMARY { price } else { 50 })
                    })
            })
            .collect(),
    }
}

fn evidence(machines: Vec<Machine>) -> Evidence {
    Evidence {
        schema_version: 1,
        build: Build {
            git_commit: [1; 20],
            cargo_lock_sha256: [2; 32],
            release: true,
            rustc_version: [1, 100, 0],
            sqlite_version: [3, 1, 0],
            rusqlite_version: None,
            redb_version: [1, 0, 0],
            libsodium_version: [1, 0, 1],
            commands: vec![vec!["collective-storage-trial".into(), "schedule".into()]],
        },
        machines,
    }
}

fn abstain(reason: Reason) -> Verdict {
    Verdict::NoWinner { reason }
}

#[test]
fn match_seeds_before_comparing_and_never_rank_the_control_or_pool_machines() {
    let mut linux = machine(7, Platform::LinuxExt4, [45, 50, 60]);
    for s in linux.series.iter_mut().filter(|s| s.condition == PRIMARY) {
        for p in &mut s.pairs {
            if p.seed % 2 == 0 {
                for ns in &mut p
                    .protected
                    .measurement
                    .as_mut()
                    .unwrap()
                    .timings
                    .operations_ns
                {
                    *ns -= 10 * MS;
                }
            }
        }
        if s.candidate == Sqlite {
            s.pairs.reverse();
        }
    }
    let mac = machine(8, Platform::MacosApfs, [45, 50, 60]);
    let report = companion(evidence(vec![mac, linux])).unwrap();
    let result = &report.analysis;
    assert_eq!(result.verdict, Verdict::Speed { candidate: Sqlite });
    let win = &result.decisions[0].comparisons[0].warm_blog_p95_save;
    assert_eq!(win.ci95_ns, [5_000_000; 2]);
    assert_eq!(win.median_reduction_percent, Some(10.0));
    let row = result
        .summaries
        .iter()
        .find(|s| s.machine == 8 && s.condition == PRIMARY && s.candidate == Sqlite)
        .unwrap();
    assert_eq!(
        row.protection_overhead.as_ref().unwrap()[&Metric::SaveP95Ns]
            .delta
            .median,
        5_000_000
    );

    let mut input = report.evidence;
    let s = input.machines[1]
        .series
        .iter_mut()
        .find(|s| s.condition == PRIMARY && s.candidate == Redb)
        .unwrap();
    *s = series(PRIMARY, Redb, 30);
    assert_eq!(
        analyze(&mut input).verdict,
        abstain(Reason::ConflictingWinners)
    );
    input.machines[1].series[0].pairs[0].seed = 2;
    assert_eq!(
        analyze(&mut input).verdict,
        abstain(Reason::MissingEvidence)
    );
}

#[test]
fn one_breach_vetoes_everywhere_and_failures_never_become_shorter_percentiles() {
    let mut linux = machine(1, Platform::LinuxExt4, [45, 50, 60]);
    let mac = machine(2, Platform::MacosApfs, [45, 50, 60]);
    linux.series[0].pairs[29]
        .protected
        .measurement
        .as_mut()
        .unwrap()
        .engine
        .peak_cache_bytes = LIMITS.cache_bytes + 1;
    let report = companion(evidence(vec![linux, mac])).unwrap();
    assert_eq!(report.analysis.verdict, Verdict::Speed { candidate: Redb });
    let summary = &report.analysis.summaries[0];
    assert_eq!((summary.failed_protected, summary.pairs), (1, 30));
    assert!(summary.protected.is_none() && summary.protection_overhead.is_none());
    let mut input = report.evidence;
    input.machines[1].safety[2]
        .failures
        .push(Failure::Protection);
    assert_eq!(
        analyze(&mut input).verdict,
        Verdict::Feasibility { candidate: Redb }
    );
    input.machines[0].safety[1]
        .failures
        .push(Failure::LostAcknowledgedData);
    assert_eq!(
        analyze(&mut input).verdict,
        abstain(Reason::NoEligibleCandidate)
    );
}

#[test]
fn nested_scanner_failure_overrides_a_clean_aggregate_before_speed_comparison() {
    use crate::report::safety::{Check, Exercise, Trials};

    let mut linux = machine(1, Platform::LinuxExt4, [30, 45, 60]);
    linux.safety[0].trials = Some(Trials {
        boundary: Sqlite.into(),
        input_sha256: [1; 32],
        hardware_power_loss_tested: false,
        checks: BTreeMap::from([(
            Exercise::ColdImages,
            Check {
                cases: 2,
                failures: vec![Failure::ColdImageLeak],
            },
        )]),
        flush_order: vec![],
    });
    let mac = machine(2, Platform::MacosApfs, [30, 45, 60]);
    let report = companion(evidence(vec![linux, mac])).unwrap();
    assert_eq!(report.analysis.failure_count, 1);
    assert_eq!(report.analysis.verdict, Verdict::Speed { candidate: Redb });
    assert!(!report.analysis.not_vetoed.contains(&Sqlite));
    let mut roundtrip =
        serde_json::from_value(serde_json::to_value(report.evidence).unwrap()).unwrap();
    assert_eq!(analyze(&mut roundtrip).failure_count, 1);
}

#[test]
fn non_vetoing_safety_failures_yield_missing_evidence_without_vetoing() {
    use crate::report::safety::{Check, Exercise, Trials};

    for failure in [
        Failure::Interrupted,
        Failure::CountersUnavailable,
        Failure::UnverifiedCache,
        Failure::Io,
    ] {
        // One candidate interrupted/incomplete keeps every candidate in `not_vetoed`.
        let mut linux = machine(1, Platform::LinuxExt4, [30, 45, 60]);
        let mac = machine(2, Platform::MacosApfs, [30, 45, 60]);
        linux.safety[0].failures.push(failure);
        let mut single = evidence(vec![linux, mac]);
        let single_result = analyze(&mut single);
        assert_eq!(single_result.verdict, abstain(Reason::MissingEvidence));
        assert_eq!(single_result.not_vetoed, BTreeSet::from(Candidate::ALL));
        assert_eq!(single_result.failure_count, 1);

        // All three candidates interrupted still report MissingEvidence, not NoEligibleCandidate.
        let mut linux = machine(1, Platform::LinuxExt4, [30, 45, 60]);
        let mac = machine(2, Platform::MacosApfs, [30, 45, 60]);
        for safety in &mut linux.safety {
            safety.trials = Some(Trials {
                boundary: safety.candidate.into(),
                input_sha256: [1; 32],
                hardware_power_loss_tested: false,
                checks: BTreeMap::from([(
                    Exercise::FlushCuts,
                    Check {
                        cases: 1,
                        failures: vec![failure],
                    },
                )]),
                flush_order: vec![],
            });
        }
        let mut all = evidence(vec![linux, mac]);
        let all_result = analyze(&mut all);
        assert_eq!(all_result.verdict, abstain(Reason::MissingEvidence));
        assert_eq!(all_result.not_vetoed, BTreeSet::from(Candidate::ALL));
        assert_eq!(all_result.failure_count, 3);
    }

    // By contrast, database corruption during crash recovery vetoes that candidate
    // and lets the remaining rivals be compared.
    let mut linux = machine(1, Platform::LinuxExt4, [30, 45, 60]);
    linux.safety[0].trials = Some(Trials {
        boundary: Sqlite.into(),
        input_sha256: [1; 32],
        hardware_power_loss_tested: false,
        checks: BTreeMap::from([(
            Exercise::FlushCuts,
            Check {
                cases: 1,
                failures: vec![Failure::CorruptLocalData],
            },
        )]),
        flush_order: vec![],
    });
    let mac = machine(2, Platform::MacosApfs, [30, 45, 60]);
    let mut corrupted = evidence(vec![linux, mac]);
    let result = analyze(&mut corrupted);
    assert_eq!(result.verdict, Verdict::Speed { candidate: Redb });
    assert_eq!(result.not_vetoed, BTreeSet::from([Redb, Files]));
}

#[test]
fn absent_assessments_and_unknown_device_writes_cannot_select_a_faster_rival() {
    let mut linux = machine(1, Platform::LinuxExt4, [45, 50, 60]);
    let mac = machine(2, Platform::MacosApfs, [45, 50, 60]);
    linux.series[2].pairs[0]
        .protected
        .measurement
        .as_mut()
        .unwrap()
        .engine
        .device_write_bytes = None;
    let mut input = evidence(vec![linux, mac]);
    assert_eq!(
        analyze(&mut input).verdict,
        abstain(Reason::MissingEvidence)
    );
    input.machines[0].series[2].pairs[0]
        .protected
        .measurement
        .as_mut()
        .unwrap()
        .engine
        .device_write_bytes = Some(100);
    input.machines[0].safety.pop();
    assert_eq!(
        analyze(&mut input).verdict,
        abstain(Reason::MissingEvidence)
    );
}

fn projected(prices: [u64; 3]) -> Protected {
    let mut result = Protected::new();
    for condition in Condition::all() {
        for (candidate, price) in Candidate::ALL.into_iter().zip(prices) {
            let m = sample(
                condition.phase,
                if condition == PRIMARY { price } else { 50 },
            );
            let columns = metrics(condition.phase, &m)
                .unwrap()
                .into_iter()
                .map(|(metric, value)| (metric, [value; 30]))
                .collect();
            result.insert((condition, candidate), columns);
        }
    }
    result
}

#[test]
fn primary_must_clear_both_practical_thresholds_against_every_rival() {
    let verdict = |prices| decide(1, &BTreeSet::from(Candidate::ALL), &projected(prices)).verdict;
    assert_eq!(verdict([45, 60, 50]), Verdict::Speed { candidate: Sqlite });
    assert_eq!(verdict([35, 60, 39]), abstain(Reason::InconclusiveGain));
    assert_eq!(verdict([55, 60, 70]), abstain(Reason::InconclusiveGain));
    assert_eq!(verdict([45, 60, 45]), abstain(Reason::Tie));
}

#[test]
fn any_guarded_cost_against_even_the_slowest_rival_can_veto_a_win() {
    use Metric::*;
    let eligible = BTreeSet::from(Candidate::ALL);
    let mut input = projected([45, 50, 60]);
    for metric in [
        ReadP95Ns,
        SaveP95Ns,
        FirstOpenNs,
        ElapsedNs,
        CpuNs,
        PeakRssBytes,
        PeakDiskBytes,
        DeviceWriteBytes,
    ] {
        let phase = if metric == SaveP95Ns {
            Phase::Edit
        } else {
            Phase::Read
        };
        let condition = Condition {
            case: Case::Media,
            cache_state: CacheState::Cold,
            phase,
        };
        let key = (condition, Files);
        let before = input[&key][&metric];
        let mut check = |value| {
            input.get_mut(&key).unwrap().insert(metric, [value; 30]);
            decide(1, &eligible, &input).verdict
        };
        assert_eq!(
            check(before[0] * 9 / 10),
            abstain(Reason::Regression),
            "{metric:?}"
        );
        assert_eq!(check(before[0]), Verdict::Speed { candidate: Sqlite });
    }
    let warm = Condition {
        phase: Phase::Read,
        ..PRIMARY
    };
    input
        .get_mut(&(warm, Sqlite))
        .unwrap()
        .insert(FirstOpenNs, [5 * MS; 30]);
    assert_eq!(
        decide(1, &eligible, &input).verdict,
        Verdict::Speed { candidate: Sqlite }
    );
}

#[test]
fn companion_is_canonical_redacted_and_never_synthesizes_device_counts() {
    let mut host = machine(1, Platform::LinuxExt4, [45, 50, 60]);
    host.series.truncate(1);
    let mut input = evidence(vec![host]);
    let raw = serde_json::to_string(&input).unwrap();
    let report = companion(serde_json::from_str(&raw).unwrap()).unwrap();
    let json = crate::canonical(&report).unwrap();
    let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(parsed["schema_version"], 1);
    assert_eq!(parsed["record_kind"], "non_simulated_report");
    assert_eq!(parsed["analysis"]["verdict"]["reason"], "missing_evidence");
    let counters = &parsed["evidence"]["machines"][0]["series"][0]["pairs"][0]["protected"]["measurement"]
        ["engine"];
    assert_eq!(
        counters.get("device_read_bytes"),
        Some(&serde_json::Value::Null)
    );
    assert_eq!(counters["device_write_bytes"], 100);
    assert_eq!(serde_json::to_string(&parsed).unwrap(), json);
    input.build.commands[0].push("/private/example".into());
    assert!(companion(input).is_err());
}

#[test]
fn provisional_macos_scope_allows_macos_only_without_hardware_power_loss() {
    use crate::report::companion_with_scope;
    use crate::report::safety::{Check, Event, Exercise, Point, Trials};

    fn bracket(event: Event) -> [Point; 2] {
        [
            Point {
                event,
                after: false,
            },
            Point { event, after: true },
        ]
    }

    fn flush_order(candidate: Candidate, revision: u64) -> Vec<Point> {
        let mut points = Vec::new();
        if candidate == Files {
            if revision <= 3 {
                points.extend(bracket(Event::Create));
                points.extend(bracket(Event::FileWrite));
                points.extend(bracket(Event::FileSync));
            }
            points.extend(bracket(Event::DirectorySync));
        }
        match candidate {
            Redb => {
                points.extend(bracket(Event::RedbWrite));
                points.extend(bracket(Event::RedbSync));
                points.extend(bracket(Event::RedbWrite));
                points.extend(bracket(Event::RedbSync));
            }
            Sqlite | Files => {
                points.extend(bracket(Event::SqliteWrite));
                points.extend(bracket(Event::SqliteSyncProxy));
            }
        }
        if revision == 5 {
            points.extend(bracket(Event::Delete));
        }
        points.extend(bracket(Event::Commit));
        if candidate == Files && revision == 5 {
            points.extend(bracket(Event::Unlink));
        }
        points.extend(bracket(Event::DirectorySync));
        points.extend(bracket(Event::Reply));
        points
    }

    fn synthetic_trials(candidate: Candidate) -> Trials {
        use Exercise::*;
        let order: Vec<_> = (1..=5).map(|rev| flush_order(candidate, rev)).collect();
        let flush_cases = order.iter().map(Vec::len).sum::<usize>() as u32;
        let mut checks = BTreeMap::from([
            (
                FlushCuts,
                Check {
                    cases: flush_cases,
                    failures: vec![],
                },
            ),
            (
                RecoveryCuts,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
            (
                SyncError,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
            (
                DirectorySyncError,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
            (
                ProcessKill,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
            (
                Rollback,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
            (
                CorruptRecords,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
            (
                KeyAccess,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
            (
                Reservations,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
            (
                Contention,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
            (
                ColdImages,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
            (
                IndependentStores,
                Check {
                    cases: 1,
                    failures: vec![],
                },
            ),
        ]);
        if candidate != Sqlite {
            for ex in [ShortWrite, TornWrite, LostWrite, ReorderedWrites, FullDisk] {
                checks.insert(
                    ex,
                    Check {
                        cases: 1,
                        failures: vec![],
                    },
                );
            }
        }
        if candidate != Redb {
            for ex in [WalFrames, CheckpointPages, FileSizeLimit] {
                checks.insert(
                    ex,
                    Check {
                        cases: 1,
                        failures: vec![],
                    },
                );
            }
        }
        Trials {
            boundary: candidate.into(),
            input_sha256: [7; 32],
            hardware_power_loss_tested: false,
            checks,
            flush_order: order,
        }
    }

    let mut mac = machine(1, Platform::MacosApfs, [45, 50, 60]);
    for safety in &mut mac.safety {
        safety.trials = Some(synthetic_trials(safety.candidate));
    }
    let mut linux = machine(2, Platform::LinuxExt4, [45, 50, 60]);
    for safety in &mut linux.safety {
        safety.trials = Some(synthetic_trials(safety.candidate));
    }
    // Even with both platforms, full scope rejects hardware_power_loss_tested: false.
    let mut dual_without_hw = evidence(vec![linux, machine(1, Platform::MacosApfs, [45, 50, 60])]);
    for safety in &mut dual_without_hw.machines[1].safety {
        safety.trials = Some(synthetic_trials(safety.candidate));
    }
    assert_eq!(
        analyze(&mut dual_without_hw).verdict,
        abstain(Reason::MissingEvidence)
    );

    let mut full_input = evidence(vec![mac]);
    full_input.build.commands.push(vec![
        "collective-storage-trial".into(),
        "analyze".into(),
        "--provisional-macos".into(),
    ]);
    assert_eq!(
        analyze(&mut full_input).verdict,
        abstain(Reason::MissingEvidence)
    );

    let report = companion_with_scope(full_input, Scope::ProvisionalMacosApfs).unwrap();
    assert_eq!(report.analysis.scope, Scope::ProvisionalMacosApfs);
    assert_eq!(
        report.analysis.verdict,
        Verdict::Speed { candidate: Sqlite }
    );
    let parsed: serde_json::Value = serde_json::to_value(&report).unwrap();
    assert_eq!(parsed["analysis"]["scope"], "provisional_macos_apfs");

    // Provisional macOS scope still rejects missing DeviceWriteBytes and non-macOS platforms.
    let mut missing_writes = report.evidence;
    missing_writes.machines[0].series[0].pairs[0]
        .protected
        .measurement
        .as_mut()
        .unwrap()
        .engine
        .device_write_bytes = None;
    assert_eq!(
        analyze_with_scope(&mut missing_writes, Scope::ProvisionalMacosApfs).verdict,
        abstain(Reason::MissingEvidence)
    );

    let mut linux_only = evidence(vec![machine(1, Platform::LinuxExt4, [45, 50, 60])]);
    assert_eq!(
        analyze_with_scope(&mut linux_only, Scope::ProvisionalMacosApfs).verdict,
        abstain(Reason::MissingEvidence)
    );
}
