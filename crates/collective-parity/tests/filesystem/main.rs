//! Same public input, two independent publishers and real local-first readers.
//! The preview only accepts an isolated control directory in debug builds.
#![cfg(all(debug_assertions, any(target_os = "linux", target_os = "macos")))]

mod membership;
mod relay;
mod simulated;
mod standalone;

use std::sync::Mutex;
use std::time::Duration;

use collective_fs::draft::directory::Directory;
use collective_fs::draft::file::File;
use collective_fs::draft::snapshot::{Snapshot, SnapshotEntry, SnapshotLimits, build_snapshot};
use collective_host::{GetObjectRequest, OP_GET_OBJECT};
use collective_object::{Cid, FormatPolicy};
use collective_transport::OperationId;

const DRAFT: FormatPolicy = FormatPolicy::AllowDraft;
const DIRECTORY: &str = "town-history";
const PAGE: &str = "town-history/page-07.txt";
const SIBLING: &str = "town-history/page-08.txt";
const ABSENT: &str = "town-history/absent.txt";

struct Fixture {
    files: [(&'static str, Vec<u8>); 3],
    snapshot: Snapshot,
    path: [Cid; 4],
    sibling: Cid,
}

impl Fixture {
    fn new() -> Self {
        // town-history-v1 from `collective-sim-cli filesystem-read`.
        let files = [
            (PAGE, b"1890\n".repeat(1024)),
            (SIBLING, b"1891\n".to_vec()),
            ("atlas/legend.txt", b"North\n".to_vec()),
        ];
        let entries = files
            .each_ref()
            .map(|(path, bytes)| SnapshotEntry::File { path, bytes });
        let limits = SnapshotLimits {
            max_entries: 5,
            max_content_bytes: 8192,
        };
        let snapshot = build_snapshot(&entries, limits, DRAFT).unwrap();
        let root = snapshot.root();
        assert_eq!(
            root.cid().to_text(),
            "818120339cbc7fc5153fdf0107bcc7ed6109e9389b74952117c8614b721ec829854142"
        );

        // Derive the only permitted path from verified objects, not batch
        // order, either reader's traversal, or the number of requests.
        let raw = |cid: &Cid| {
            snapshot
                .objects()
                .iter()
                .find(|object| object.cid() == cid)
                .unwrap()
                .raw_bytes()
        };
        let archive = Directory::decode(root, raw(root.cid()), DRAFT).unwrap();
        let town = &archive.lookup(DIRECTORY).unwrap().unwrap().child;
        let listing = Directory::decode(town, raw(town.cid()), DRAFT).unwrap();
        let page = &listing.lookup("page-07.txt").unwrap().unwrap().child;
        let sibling = &listing.lookup("page-08.txt").unwrap().unwrap().child;
        let file = File::decode(page, raw(page.cid()), DRAFT).unwrap();
        let [data] = file.parts() else {
            panic!("expected one non-inline data object");
        };
        Self {
            files,
            path: [root, town, page, &data.child].map(|r| r.cid().clone()),
            sibling: sibling.cid().clone(),
            snapshot,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    Join,
    List,
    BadReply,
    Retry,
    FirstOpen,
    Repeat,
    OfflineHit,
    OfflineAbsent,
    OfflineMiss,
}

// Discard the first reader before measuring the clean cold path.
const SESSIONS: [&[Step]; 2] = [
    &[Step::Join, Step::List, Step::BadReply, Step::Retry],
    &[
        Step::Join,
        Step::List,
        Step::FirstOpen,
        Step::Repeat,
        Step::OfflineHit,
        Step::OfflineAbsent,
        Step::OfflineMiss,
    ],
];

#[derive(Default)]
struct Requests {
    cids: Mutex<Vec<Cid>>,
    corrupt_once: Mutex<Option<Cid>>,
}

impl Requests {
    fn corrupt_next(&self, cid: &Cid) {
        *self.corrupt_once.lock().unwrap() = Some(cid.clone());
    }

    fn record(&self, op: &OperationId, payload: &[u8]) -> (Cid, bool) {
        assert_eq!(op, &OP_GET_OBJECT);
        let cid = GetObjectRequest::decode(payload).unwrap().into_cid();
        let corrupt = self
            .corrupt_once
            .lock()
            .unwrap()
            .take_if(|target| *target == cid)
            .is_some();
        self.cids.lock().unwrap().push(cid.clone());
        (cid, corrupt)
    }

    fn take(&self) -> Vec<Cid> {
        assert!(self.corrupt_once.lock().unwrap().is_none(), "fault missed");
        std::mem::take(&mut *self.cids.lock().unwrap())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Traffic {
    Exchanges {
        requested: Vec<Cid>,
        request_bytes: u64,
        reply_bytes: u64,
    },
    // A failed dial in simulation sends nothing. The loopback observer
    // sees the attempt, but no request reaches the departed publisher.
    Unreachable(Cid),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Failure {
    Integrity,
    NameAbsent,
    Unreachable,
}

#[derive(Clone)]
struct Observation {
    result: Result<Vec<u8>, Failure>,
    traffic: Traffic,
    cache_bytes: u64,
}

impl Observation {
    fn compare(&self, step: Step, actual: &Self) -> Result<(), String> {
        if self.traffic != actual.traffic {
            return Err(format!(
                "{step:?}: GetObject mismatch: simulator {:?}, standalone {:?}",
                self.traffic, actual.traffic
            ));
        }
        if self.cache_bytes != actual.cache_bytes {
            return Err(format!(
                "{step:?}: cached bytes: simulator {}, standalone {}",
                self.cache_bytes, actual.cache_bytes
            ));
        }
        match (&self.result, &actual.result) {
            (Ok(a), Ok(b)) if a != b => {
                let offset = a.iter().zip(b).take_while(|(x, y)| x == y).count();
                Err(format!(
                    "{step:?}: output differs at byte {offset} (simulator {} B, standalone {} B)",
                    a.len(),
                    b.len()
                ))
            }
            (a, b) if a != b => Err(format!(
                "{step:?}: outcome (byte count or failure): simulator {:?}, standalone {:?}",
                a.as_ref().map(Vec::len),
                b.as_ref().map(Vec::len)
            )),
            _ => Ok(()),
        }
    }
}

#[tokio::test]
async fn verified_reads_match_standalone_processes() {
    let binary = standalone::binary();
    let fixture = Fixture::new();
    let expected = simulated::run(&fixture);
    tokio::time::timeout(
        Duration::from_secs(30),
        standalone::check(binary, &fixture, &expected),
    )
    .await
    .expect("standalone filesystem parity timed out");
}

#[test]
fn parity_rejects_same_count_sibling_substitution_and_wrong_bytes() {
    let fixture = Fixture::new();
    let run = simulated::run(&fixture);
    let (_, expected) = run
        .iter()
        .find(|(step, _)| *step == Step::FirstOpen)
        .unwrap();
    let mut wrong = expected.clone();
    let Traffic::Exchanges { requested, .. } = &mut wrong.traffic else {
        panic!("first open did not fetch the page");
    };
    requested[0] = fixture.sibling;
    let error = expected.compare(Step::FirstOpen, &wrong).unwrap_err();
    assert!(error.contains("FirstOpen: GetObject mismatch"), "{error}");

    let mut wrong = expected.clone();
    wrong.result.as_mut().unwrap()[17] ^= 1;
    let error = expected.compare(Step::FirstOpen, &wrong).unwrap_err();
    assert!(
        error.contains("FirstOpen: output differs at byte 17"),
        "{error}"
    );

    let (_, cached) = run
        .iter()
        .find(|(step, _)| *step == Step::OfflineHit)
        .unwrap();
    let mut extra = cached.clone();
    let Traffic::Exchanges { requested, .. } = &mut extra.traffic else {
        panic!("expected a cached read");
    };
    requested.push(fixture.path[0].clone());
    assert!(cached.compare(Step::OfflineHit, &extra).is_err());
}
