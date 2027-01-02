//! Only the event order, counts and closed failure vocabulary leave the lab.
//! No file offsets, names, keys, selectors, image bytes or backend errors.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::schedule::Candidate;
use crate::telemetry::Failure;
use crate::workload::Key;

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Boundary {
    SqliteWalFrameAndPageImageVfsProxy,
    RedbStorageBackend,
    FileIoAndSqliteWalFrameAndPageImageVfsProxy,
}

impl From<Candidate> for Boundary {
    fn from(candidate: Candidate) -> Self {
        match candidate {
            Candidate::Sqlite => Self::SqliteWalFrameAndPageImageVfsProxy,
            Candidate::Redb => Self::RedbStorageBackend,
            Candidate::Files => Self::FileIoAndSqliteWalFrameAndPageImageVfsProxy,
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Exercise {
    FlushCuts,
    RecoveryCuts,
    ShortWrite,
    TornWrite,
    LostWrite,
    ReorderedWrites,
    FullDisk,
    SyncError,
    DirectorySyncError,
    WalFrames,
    CheckpointPages,
    FileSizeLimit,
    ProcessKill,
    Rollback,
    CorruptRecords,
    KeyAccess,
    Reservations,
    Contention,
    ColdImages,
    IndependentStores,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Event {
    Create,
    FileWrite,
    FileSync,
    DirectorySync,
    Unlink,
    RedbWrite,
    Resize,
    RedbSync,
    SqliteWrite,
    SqliteSyncProxy,
    Commit,
    Reply,
    Delete,
    Rollback,
    Checkpoint,
    Compact,
    VacuumPage,
    RecoverOpen,
    Authenticate,
    VerifyPage,
    Reconcile,
    RecoverySync,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Point {
    pub event: Event,
    pub after: bool,
}

/// Check both edges of each call, and publication order independently of
/// the recovered bytes (the OS may have retained unsynced writes).
pub fn ordered(candidate: Candidate, revision: u64, order: &[Point]) -> bool {
    use Event::*;
    let mut stack = Vec::new();
    let mut done = Vec::new();
    for point in order {
        if !point.after {
            stack.push(point.event);
        } else if stack.pop() == Some(point.event) {
            done.push(point.event);
        } else {
            return false;
        }
    }
    let Some(reply) = done.iter().position(|&e| e == Reply) else {
        return false;
    };
    let Some(commit) = done[..reply].iter().position(|&e| e == Commit) else {
        return false;
    };
    let writes = &done[..commit];
    let cleanup = &done[commit + 1..reply];
    let count = |event| writes.iter().filter(|&&e| e == event).count();
    if !stack.is_empty()
        || cleanup.last() != Some(&DirectorySync)
        || (count(Delete) > 0) != (revision == 5)
        || count(Unlink) != 0
    {
        return false;
    }
    if candidate == Candidate::Redb {
        return count(RedbSync) == 2 && count(RedbWrite) >= 2;
    }
    if count(SqliteSyncProxy) != 1 || count(SqliteWrite) == 0 {
        return false;
    }
    if candidate == Candidate::Files {
        let Some(barrier) = writes.iter().position(|&e| e == DirectorySync) else {
            return false;
        };
        return (count(Create) > 0) == (revision <= 3)
            && count(Create) == count(FileWrite)
            && count(FileWrite) == count(FileSync)
            && !writes[..barrier].contains(&SqliteWrite)
            && !writes[barrier..].contains(&FileSync)
            && cleanup.iter().filter(|&&e| e == Unlink).count() == count(Delete);
    }
    true
}

#[derive(Default, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Check {
    pub cases: u32,
    pub failures: Vec<Failure>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Trials {
    pub boundary: Boundary,
    pub input_sha256: Key,
    pub hardware_power_loss_tested: bool,
    pub checks: BTreeMap<Exercise, Check>,
    pub flush_order: Vec<Vec<Point>>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Safety {
    pub candidate: Candidate,
    pub complete: bool,
    pub failures: Vec<Failure>,
    /// Version 1 also accepts separately collected, aggregate assessments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trials: Option<Trials>,
}

impl Safety {
    /// Never let an aggregate success flag hide a failed or absent exercise.
    pub fn screen(&mut self) {
        use Exercise::*;
        let Some(trials) = &self.trials else {
            return;
        };
        // Preserve repeated failures, but do not count them twice when a
        // generated report is fed back through `analyze`.
        let mut aggregate = std::mem::take(&mut self.failures);
        for check in trials.checks.values() {
            for &failure in &check.failures {
                if let Some(i) = aggregate.iter().position(|&e| e == failure) {
                    aggregate.swap_remove(i);
                }
                self.failures.push(failure);
            }
        }
        self.failures.extend(aggregate);
        let ran = |exercise| trials.checks.get(&exercise).is_some_and(|c| c.cases > 0);
        self.complete &= self.failures.is_empty()
            && trials.boundary == self.candidate.into()
            && trials.flush_order.len() == 5
            && trials
                .flush_order
                .iter()
                .enumerate()
                .all(|(i, order)| ordered(self.candidate, i as u64 + 1, order))
            && trials.checks.get(&FlushCuts).is_some_and(|c| {
                c.cases as usize == trials.flush_order.iter().map(Vec::len).sum::<usize>()
            })
            && [
                FlushCuts,
                RecoveryCuts,
                SyncError,
                DirectorySyncError,
                ProcessKill,
                Rollback,
                CorruptRecords,
                KeyAccess,
                Reservations,
                Contention,
                ColdImages,
                IndependentStores,
            ]
            .into_iter()
            .all(ran)
            && (self.candidate == Candidate::Sqlite
                || [ShortWrite, TornWrite, LostWrite, ReorderedWrites, FullDisk]
                    .into_iter()
                    .all(ran))
            && (self.candidate == Candidate::Redb
                || [WalFrames, CheckpointPages, FileSizeLimit]
                    .into_iter()
                    .all(ran));
    }
}
