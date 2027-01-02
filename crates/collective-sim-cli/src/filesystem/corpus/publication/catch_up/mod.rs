//! ADR 0037: one named use after an absence. Each arm gets a fresh simulator,
//! the same P1 pin, proof grant, clock, failure targets and link seed.

mod fixture;
mod reader;
mod report;
#[cfg(test)]
mod tests;
mod wire;

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use collective_host::{CollectionStateError, HeadRejection};
use collective_object::{Cid, HeadPosition};
use collective_runtime::DurationNs;
use collective_sim::{HostConfig, SimConfig, Simulator, TraceMode};
use collective_storage::StorageUsage;
use collective_transport::TransportKind;

use super::history::{Verify, collection};
use super::{Error, Json, Site, object, ready, sha256_hex};
use crate::runner::{calendar, seed_store_objects};
use crate::traffic::{Batch, Probe};
use fixture::Trial;
use reader::{Outcome, Page, Reader};
pub(crate) use report::execute;
use wire::{Call, Script, Share};

const BUDGET: u64 = 16 << 20;
const MAX_HEADS: usize = 128;
const MAX_TREE_OBJECTS: usize = 64;
const MAX_CALLS: usize = 1024;
const MAX_TEMP: usize = 64 << 10;
const MAX_WIRE: u64 = 2 << 20;
const MAX_TIME: DurationNs = DurationNs::from_secs(300);
const PAUSED_PREFIX: u64 = 17;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Arm {
    Fixed,
    Follow,
    Every,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    Available,
    Intermediate,
    Root,
    Proof,
    Policy,
    Stale,
    Conflict,
    BadSignature,
    Corrupt,
    Retry,
    MidRead,
}

impl Fault {
    fn name(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::Intermediate => "withhold_p2_tree",
            Self::Root => "withhold_newest_root",
            Self::Proof => "withhold_p2_head",
            Self::Policy => "withhold_policy",
            Self::Stale => "expired_head",
            Self::Conflict => "rival_head",
            Self::BadSignature => "bad_signature",
            Self::Corrupt => "corrupt_newest_root",
            Self::Retry => "drop_first_newest_root_request",
            Self::MidRead => "pause_p1_during_check",
        }
    }

    fn expected(self, arm: Arm) -> Outcome {
        if arm == Arm::Fixed {
            return Outcome::Fixed;
        }
        match self {
            Self::Intermediate if arm == Arm::Every => Outcome::MissingIntermediate,
            Self::Root => Outcome::MissingRoot,
            Self::Proof => Outcome::ProofGap,
            Self::Policy => Outcome::PolicyGap,
            Self::Stale => Outcome::Stale,
            Self::Conflict => Outcome::Conflict,
            Self::BadSignature => Outcome::BadSignature,
            Self::Corrupt => Outcome::CorruptRoot,
            _ => Outcome::Updated,
        }
    }
}

#[derive(Clone, Copy)]
struct Case {
    days: u64,
    missed: usize,
    skipped: usize,
    fault: Fault,
}

impl Case {
    fn name(self) -> String {
        format!("{}d-{}public-{}", self.days, self.missed, self.fault.name())
    }
}

#[derive(Debug, PartialEq)]
struct Run {
    schedule: String,
    initial: StorageUsage,
    retained: StorageUsage,
    metadata: Batch,
    content: Batch,
    calls: Vec<Call>,
    outcome: Outcome,
    floor: HeadPosition,
    selected: u64,
    root: Cid,
    page_hash: String,
    resumed_hash: Option<String>,
    behind: u64,
    elapsed_ns: u64,
    usable_ns: Option<u64>,
    reused: u64,
    peak: usize,
}

impl Run {
    fn tx(&self) -> u64 {
        self.metadata.wire.tx_bytes + self.content.wire.tx_bytes
    }

    fn ttfp(&self) -> Option<u64> {
        matches!(self.outcome, Outcome::Updated | Outcome::Fixed).then_some(self.elapsed_ns)
    }
}

impl Trial {
    fn audit_page(&self, arm: Arm, page: &Page) -> Result<(), Error> {
        let expected = self.case.fault.expected(arm);
        let first = &self.releases[0];
        let target = if expected == Outcome::Updated {
            self.newest()
        } else {
            first
        };
        let paused =
            (self.case.fault == Fault::MidRead).then_some((first.tree.root.cid(), &first.post));
        if page.outcome != expected
            || page.number != target.number
            || page.root != *target.tree.root.cid()
            || page.bytes != target.post
            || page.resumed.as_ref().map(|(root, bytes)| (root, bytes)) != paused
            || page.usable.is_some() != (expected == Outcome::Updated)
        {
            return Err(format!(
                "wrong page, mixed roots or unsafe selection: {:?}, expected {expected:?}",
                page.outcome
            )
            .into());
        }
        Ok(())
    }

    async fn audit_state(&self, site: &Site, outcome: Outcome) -> Result<HeadPosition, Error> {
        let id = collection()?;
        let state = site.host.collection_state(&id, &Verify).await?;
        let first = &self.heads[0];
        let latest = self.heads.last().ok_or("no update")?;
        let advanced = !matches!(
            outcome,
            Outcome::Fixed | Outcome::PolicyGap | Outcome::BadSignature
        );
        let active = if outcome == Outcome::Updated {
            latest
        } else {
            first
        };
        if state.latest_verified_head.as_ref() != Some(if advanced { latest } else { first })
            || state.active_readable_head.as_ref() != Some(active)
            || state.head_conflict.is_some() != (outcome == Outcome::Conflict)
            || state.quarantined_publishers.is_empty() == (outcome == Outcome::Conflict)
        {
            return Err("lost rollback floor, readable head or conflict evidence".into());
        }
        // A late, correctly signed lower update must fail even when the higher
        // head never became readable. This local probe is outside the read.
        if advanced {
            let old = &self.heads[self.heads.len() - 2];
            if !matches!(
                site.host.accept_head(&id, old, &Verify).await,
                Err(CollectionStateError::Head(HeadRejection::Rollback { .. }))
            ) || site.host.collection_state(&id, &Verify).await? != state
            {
                return Err("rollback accepted or modified retained state".into());
            }
        }
        let store = site.ctx.store();
        let mut pins = BTreeSet::from([first.target_cid().clone(), first.policy_cid().clone()]);
        pins.insert(state.policy_chain.active_policy_cid().clone());
        if store.durable_pinned_cids() != pins
            || site.host.store().pinned_cids().await? != pins
            || self.releases[0]
                .grant
                .iter()
                .any(|(cid, raw)| store.get_durable_object(cid).as_ref() != Some(raw))
        {
            return Err("lost fixed pin, incomplete P1 or unrequested retention".into());
        }
        state
            .local_head_pos()
            .ok_or_else(|| "missing rollback floor".into())
    }

    fn audit_calls(&self, arm: Arm, run: &Run) -> Result<(), Error> {
        let (proofs, content) = run.calls.split_at(run.metadata.requests as usize);
        if arm == Arm::Fixed {
            if !run.calls.is_empty() || run.tx() != 0 || run.initial != run.retained {
                return Err("fixed reader changed or sent subscription traffic".into());
            }
            return Ok(());
        }
        let tip = self.heads.last().ok_or("no tip")?;
        let mut required = vec![
            Call::Summary,
            Call::Certificate,
            Call::Object(tip.policy_cid().clone()),
        ];
        let check_ancestry = !matches!(
            run.outcome,
            Outcome::PolicyGap | Outcome::Stale | Outcome::Conflict | Outcome::BadSignature
        );
        if check_ancestry {
            for (head, release) in self.heads[2..].iter().zip(&self.releases[1..]).rev() {
                let previous = head.prev_head_hash().ok_or("missing signed predecessor")?;
                required.push(Call::Proof(previous.clone()));
                if Some(previous) == self.grant.missing_proof.as_ref() {
                    break;
                }
                required.push(Call::Object(release.commit.clone()));
            }
        }
        if proofs != required {
            return Err("incomplete or extra authority or ancestry traffic".into());
        }
        let mut expected = BTreeSet::new();
        if check_ancestry && run.outcome != Outcome::ProofGap {
            if arm == Arm::Every && run.outcome != Outcome::MissingIntermediate {
                for release in &self.releases[1..self.case.missed] {
                    expected.extend(release.tree.objects.keys().cloned());
                }
            }
            match run.outcome {
                Outcome::Updated if arm == Arm::Every => {
                    expected.extend(self.newest().tree.objects.keys().cloned())
                }
                Outcome::Updated => expected.extend(self.path.iter().cloned()),
                Outcome::MissingIntermediate => {
                    expected.insert(self.releases[1].tree.root.cid().clone());
                }
                _ => {
                    expected.insert(self.newest().tree.root.cid().clone());
                }
            }
            expected.retain(|c| !self.releases[0].tree.objects.contains_key(c));
        }
        let retry = usize::from(self.case.fault == Fault::Retry);
        let requested = content
            .iter()
            .filter_map(|c| match c {
                Call::Object(cid) => Some(cid.clone()),
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        let unavailable = usize::from(matches!(
            run.outcome,
            Outcome::ProofGap
                | Outcome::PolicyGap
                | Outcome::MissingRoot
                | Outcome::MissingIntermediate
        ));
        if requested != expected
            || content.len() != expected.len() + retry
            || run.metadata.retries + run.content.retries != retry
            || run.metadata.not_found + run.content.not_found != unavailable
            || run.metadata.failed + run.content.failed
                != unavailable + retry + usize::from(run.outcome == Outcome::CorruptRoot)
        {
            return Err("unexpected body requests, retries or missing fault evidence".into());
        }
        Ok(())
    }
}

fn run(
    trial: &Trial,
    seed: u64,
    config: &HostConfig,
    transport: TransportKind,
    arm: Arm,
) -> Result<(Run, String), Error> {
    let mut sim = Simulator::new(SimConfig::new(seed).with_trace_mode(TraceMode::FingerprintOnly));
    let probe = Probe::default();
    let mut sam = Site::publisher(sim.add_host(config.clone())?)?;
    let site = Site::reader(sim.add_host(config.clone())?, &sam, &probe)?;
    let first = &trial.releases[0];
    let mut reader = ready(async {
        sam.save(&trial.plan, 0).await?;
        let blocks: Vec<_> = first
            .grant
            .iter()
            .map(|(cid, raw)| (cid.clone(), raw.clone()))
            .collect();
        seed_store_objects(site.ctx.store(), &blocks, &[]).await?;
        Reader::join(
            site.host.clone(),
            sam.host.peer_id().clone(),
            trial.heads[0].clone(),
            arm,
        )
        .await
    })?;
    let initial = site.ctx.store().usage_snapshot();
    let schedule =
        calendar::during_absence(&mut sim, site.ctx.host_id(), trial.case.days, |sim| {
            trial.publish(sim, &mut sam, site.ctx.host_id())
        })?;
    let start = sim.now().as_nanos();
    let before = sim.network_telemetry();
    if start != DurationNs::from_secs(trial.case.days * 86_400).0
        || before.total_tx_bytes() != 0
        || before.per_host.values().any(|h| h.requests_sent != 0)
        || initial != site.ctx.store().usage_snapshot()
        || !initial.is_within_budget()
        || !sam.ctx.store().usage_snapshot().is_within_budget()
    {
        return Err("unmatched return time, budget or work during absence".into());
    }
    if !sam.ctx.register_handler(Arc::new(Share {
        grant: trial.grant.clone(),
        inner: sam.host.peer_handler(),
    })) {
        return Err("failed to install publication grant".into());
    }
    let script = Arc::new(Script {
        from: site.ctx.host_id(),
        to: sam.ctx.host_id(),
        transport,
        grant: trial.grant.clone(),
        root: trial.newest().tree.root.cid().clone(),
        fault: trial.case.fault,
        calls: Mutex::default(),
    });
    let hook = sim.add_fault_hook(script.clone());
    let pause = trial.case.fault == Fault::MidRead;
    let (reader, check) = sim.block_on(async move {
        let check = reader.check(pause).await?;
        Ok::<_, Error>((reader, check))
    })??;
    let middle = sim.network_telemetry();
    let metadata = probe.finish_batch(&before, &middle)?;
    let page = sim.block_on(reader.open(check))??;
    trial.audit_page(arm, &page)?;
    let floor = ready(trial.audit_state(&site, page.outcome))?;
    let content = probe.finish_batch(&middle, &sim.network_telemetry())?;
    let calls = script.finish(metadata.requests + content.requests)?;
    let retained = site.ctx.store().usage_snapshot();
    if !sim.remove_fault_hook(hook)
        || !sam.ctx.clear_handler()
        || !retained.is_within_budget()
        || sim.now().as_nanos() - start > MAX_TIME.0
        || metadata.wire.tx_bytes + content.wire.tx_bytes > MAX_WIRE
    {
        return Err("lost observer, outstanding grant or catch-up budget exceeded".into());
    }
    let warm_path_bytes = first
        .tree
        .objects
        .iter()
        .filter(|(cid, _)| page.touched.contains(*cid))
        .map(|(_, bytes)| bytes.len() as u64)
        .sum::<u64>();
    let result = Run {
        schedule,
        initial,
        retained,
        metadata,
        content,
        calls,
        outcome: page.outcome,
        floor,
        selected: page.number,
        root: page.root,
        page_hash: sha256_hex(&page.bytes),
        resumed_hash: page.resumed.map(|(_, bytes)| sha256_hex(&bytes)),
        behind: trial.newest().number - page.number,
        elapsed_ns: page.completed - start,
        usable_ns: page.usable.map(|at| at - start),
        reused: warm_path_bytes + page.reused,
        peak: page.peak,
    };
    trial.audit_calls(arm, &result)?;
    Ok((result, sim.trace_fingerprint().to_hex()))
}
