//! One serialized reconciler and one local offer. The only remote inputs
//! are replies from previously introduced contacts in this pool.

use std::sync::{Arc, Mutex};

use collective_host::replication::{RepairCheck, RepairTrial};
use collective_host::{PeerClient, RootReconciliationReport};
use collective_object::{Cid, FormatPolicy, ObjectBounds, decode_envelope};
use collective_runtime::{
    BoxFuture, ChaCha20Rng, Clock, DeterministicRng, DurationNs, InstantNs, timeout,
};
use collective_transport::{Bytes, CallOptions, OperationId, PeerId, PeerTransport};
use sha2::{Digest, Sha256};

use super::Arm;
use crate::runner::during;
use crate::scorecard::NANOS_PER_SEC as S;
use crate::traffic::Origin;

pub(super) const INTENT: OperationId = OperationId::from_static("experiment.repair.intent");
pub(super) const LIFETIME: u64 = 12 * S;
pub(super) const CHECK_LIMIT: DurationNs = DurationNs::from_secs(5);
pub(super) const RPC_LIMIT: DurationNs = DurationNs::from_secs(3);

struct Job {
    root: Cid,
    until: u64,
    advertised: bool,
}

#[derive(Clone, Default)]
pub(super) struct Local(Arc<Mutex<Option<Job>>>);

impl Local {
    pub fn begin(&self, root: &Cid, start: u64, advertised: bool) {
        *self.0.lock().expect("repair job") = Some(Job {
            root: root.clone(),
            until: start + LIFETIME,
            advertised,
        });
    }

    pub fn remaining(&self, root: &Cid, now: u64) -> u64 {
        self.0
            .lock()
            .expect("repair job")
            .as_ref()
            .filter(|job| job.advertised && job.root == *root)
            .map_or(0, |job| job.until.saturating_sub(now))
    }
}

pub(super) struct Gate {
    pub arm: Arm,
    pub me: PeerId,
    pub other: PeerId,
    pub contacts: Vec<PeerId>,
    pub clock: Arc<dyn Clock>,
    pub rng: Mutex<ChaCha20Rng>,
    pub client: PeerClient<Arc<dyn PeerTransport>>,
    pub local: Local,
    pub note: Box<dyn Fn(&'static str, u64) + Send + Sync>,
}

impl Gate {
    fn preferred(&self, root: &Cid) -> bool {
        let rank = |peer: &PeerId| {
            Sha256::new()
                .chain_update(b"repair-v1")
                .chain_update(root.as_canonical_bytes())
                .chain_update(peer.as_bytes())
                .finalize()
        };
        (self.note)("rank", 0);
        (rank(&self.me), &self.me) > (rank(&self.other), &self.other)
    }

    async fn offer(&self, root: &Cid, start: u64) -> u64 {
        (self.note)("reserve", LIFETIME);
        let response = self
            .client
            .transport()
            .request(
                &self.other,
                INTENT,
                Bytes::copy_from_slice(root.as_canonical_bytes()),
                CallOptions::new(RPC_LIMIT, 8),
            )
            .await;
        let Ok(bytes) = response else {
            (self.note)("unanswered", 0);
            return 0;
        };
        let Ok(raw) = bytes.as_ref().try_into() else {
            (self.note)("invalid_hint", 0);
            return 0;
        };
        // Anchor the remaining life at send, not receipt. Neither a delayed
        // reply nor a peer's choice of duration can extend our own deadline.
        let remaining = u64::from_be_bytes(raw);
        let now = self.clock.now().as_nanos();
        if remaining == 0 || remaining > LIFETIME || start + remaining <= now {
            (self.note)("no_live_hint", 0);
            return 0;
        }
        (self.note)("competing", remaining);
        if self.preferred(root) {
            return 0;
        }
        self.local
            .0
            .lock()
            .expect("repair job")
            .as_mut()
            .expect("active offer")
            .advertised = false;
        (self.note)("yield", 0);
        remaining
    }

    async fn begin(&self, root: &Cid) {
        let start = self.clock.now().as_nanos();
        self.local.begin(root, start, self.arm == Arm::Intent);
        let delay = match self.arm {
            Arm::Independent => unreachable!("control installs no gate"),
            Arm::Jitter => {
                (self.note)("draw", 0);
                self.rng
                    .lock()
                    .expect("repair jitter")
                    .gen_range_u64(0, LIFETIME + 1)
            }
            Arm::Rendezvous => {
                if self.preferred(root) {
                    0
                } else {
                    LIFETIME
                }
            }
            Arm::Intent => self.offer(root, start).await,
        };
        if delay > 0 {
            let until = start + delay;
            (self.note)("defer", until.saturating_sub(self.clock.now().as_nanos()));
            self.clock.sleep_until(InstantNs::from_nanos(until)).await;
        }
    }

    /// Bound the challenge to this trial's three-object tree. The client
    /// verifies each raw response before we follow links. No cache writes.
    async fn live_tree(&self, peer: &PeerId, root: &Cid) -> bool {
        let mut pending = vec![root.clone()];
        let mut fetched = 0;
        while let Some(cid) = pending.pop() {
            let Ok(raw) = self.client.get_object(peer, &cid).await else {
                return false;
            };
            let Ok(envelope) =
                decode_envelope(&raw, &ObjectBounds::DRAFT_DEFAULT, FormatPolicy::AllowDraft)
            else {
                return false;
            };
            fetched += 1;
            if fetched + pending.len() + envelope.links().len() > 3 {
                return false;
            }
            pending.extend(envelope.links().iter().cloned());
        }
        true
    }

    async fn recheck(&self, root: &Cid) -> bool {
        let mut complete = Vec::new();
        for peer in &self.contacts {
            if self
                .client
                .has_object(peer, root)
                .await
                .is_ok_and(|r| r.is_complete_copy())
            {
                complete.push(peer);
            }
        }
        if complete.len() < 3 {
            return false;
        }
        for peer in complete.into_iter().take(3) {
            if !self.live_tree(peer, root).await {
                (self.note)("failed_challenge", 0);
                return false;
            }
        }
        true
    }
}

impl RepairTrial for Gate {
    fn suppress<'a>(&'a self, root: &'a Cid, check: RepairCheck) -> BoxFuture<'a, bool> {
        Box::pin(during(Origin::Coordination, async move {
            if check == RepairCheck::Dispatch {
                self.begin(root).await;
            }
            let start = self.clock.now().as_nanos();
            let skip = match timeout(&*self.clock, CHECK_LIMIT, self.recheck(root)).await {
                Ok(skip) => skip,
                Err(_) => {
                    (self.note)("check_timeout", CHECK_LIMIT.as_nanos());
                    false
                }
            };
            let action = match (check, skip) {
                (RepairCheck::Dispatch, true) => "suppressed",
                (RepairCheck::Dispatch, false) => "dispatch",
                (RepairCheck::RootVerified, true) => "cancel_verified",
                (RepairCheck::RootVerified, false) => "continue_verified",
            };
            (self.note)(action, self.clock.now().as_nanos() - start);
            skip
        }))
    }

    fn settled(&self, report: &RootReconciliationReport) {
        let Some(job) = self
            .local
            .0
            .lock()
            .expect("repair job")
            .take_if(|job| job.root == report.root_cid)
        else {
            return;
        };
        if job.advertised {
            let expired = self.clock.now().as_nanos() >= job.until;
            (self.note)(if expired { "expired" } else { "release" }, 0);
        }
        // The host evaluated the actual local graph again after its flush.
        let status = if report.flushed && report.local_status.is_complete_copy() {
            "complete"
        } else if report.budget_exhausted {
            "no_room"
        } else if report.flushed {
            "partial"
        } else {
            "no_copy"
        };
        (self.note)(status, 0);
    }
}
