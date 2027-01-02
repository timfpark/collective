//! The only arm with an answer key. Each reconciler remembers its own
//! successful root replies. The shared view contains only *current* causes
//! keyed by opaque peer, never storage, sites, event times or a wake plan.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use collective_host::replication::DiagnosticDeferral;
use collective_object::Cid;
use collective_runtime::Clock;
use collective_sim::SimClock;
use collective_transport::PeerId;

use super::{Json, RunError, count, object};

pub(super) const CLAIM_TTL_NS: u64 = 180_000_000_000;
const MAX_DECISIONS: usize = 512;

#[derive(Clone, Copy)]
enum Cause {
    Sleep,
    Partition,
    Loss,
}

#[derive(Default)]
struct Now {
    absent: BTreeMap<PeerId, Cause>,
    decisions: Vec<Json>,
    deferred: bool,
    overflow: bool,
}

#[derive(Clone)]
pub(crate) struct Diagnostic(Arc<Mutex<Now>>);

impl Diagnostic {
    pub(super) fn new() -> Self {
        Self(Arc::default())
    }

    pub(in crate::traffic::repair) fn fresh(&self) -> Self {
        Self::new()
    }

    pub(crate) fn update(
        &self,
        sleeping: impl Iterator<Item = PeerId>,
        isolated: Option<PeerId>,
        lost: impl Iterator<Item = PeerId>,
    ) {
        let mut state = self.0.lock().expect("diagnostic lock poisoned");
        state.absent.clear();
        state.absent.extend(sleeping.map(|p| (p, Cause::Sleep)));
        if let Some(peer) = isolated {
            state.absent.insert(peer, Cause::Partition);
        }
        state.absent.extend(lost.map(|p| (p, Cause::Loss)));
    }

    pub(crate) fn gate(&self, clock: SimClock) -> Box<dyn DiagnosticDeferral> {
        Box::new(Gate {
            clock,
            claims: Mutex::default(),
            current: self.clone(),
        })
    }

    pub(in crate::traffic::repair) fn audit(&self) -> Result<Json, RunError> {
        let state = self.0.lock().expect("diagnostic lock poisoned");
        if state.overflow {
            return Err(RunError::new("diagnostic decision limit exceeded"));
        }
        Ok(Json::Array(state.decisions.clone()))
    }

    pub(super) fn deferred(&self) -> bool {
        self.0.lock().expect("diagnostic lock poisoned").deferred
    }
}

struct Gate {
    clock: SimClock,
    claims: Mutex<BTreeMap<Cid, BTreeMap<PeerId, u64>>>,
    current: Diagnostic,
}

impl DiagnosticDeferral for Gate {
    fn reply(&self, root: &Cid, peer: &PeerId, complete: bool) {
        let mut claims = self.claims.lock().expect("claim lock poisoned");
        let book = claims.entry(root.clone()).or_default();
        if complete {
            book.insert(peer.clone(), self.clock.now().as_nanos());
        } else {
            book.remove(peer);
        }
    }

    fn defer(&self, root: &Cid, present: &[PeerId], complete: usize, target: usize) -> bool {
        let now = self.clock.now().as_nanos();
        let claims = self.claims.lock().expect("claim lock poisoned");
        let mut state = self.current.0.lock().expect("diagnostic lock poisoned");
        let (mut sleep, mut partition, mut lost, mut expired) = (0, 0, 0, 0);
        let mut oldest_absent_claim_ns = None;
        for (peer, &at) in claims.get(root).into_iter().flatten() {
            let Some(cause) = state.absent.get(peer) else {
                continue;
            };
            // A loss after a reply still vetoes grace. Never count a
            // positive twice if its peer went away partway through a pass.
            let age = now - at;
            oldest_absent_claim_ns = Some(age.max(oldest_absent_claim_ns.unwrap_or(0)));
            match cause {
                Cause::Loss => lost += 1,
                _ if present.contains(peer) => {}
                _ if age >= CLAIM_TTL_NS => expired += 1,
                Cause::Sleep => sleep += 1,
                Cause::Partition => partition += 1,
            }
        }
        let defer = complete >= 2 && lost == 0 && complete + sleep + partition >= target;
        state.deferred |= defer;
        if state.decisions.len() == MAX_DECISIONS {
            state.overflow = true;
        } else {
            state.decisions.push(object([
                ("at_ns", Json::uint(now)),
                ("live_complete_claims", count(complete)),
                (
                    "oldest_absent_claim_age_ns",
                    Json::opt_uint(oldest_absent_claim_ns),
                ),
                ("fresh_sleep", count(sleep)),
                ("fresh_partition", count(partition)),
                ("lost", count(lost)),
                ("expired", count(expired)),
                ("deferred", Json::Bool(defer)),
            ]));
        }
        defer
    }
}
