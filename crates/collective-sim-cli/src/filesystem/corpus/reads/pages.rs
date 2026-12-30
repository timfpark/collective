//! Bounded, barriered waves of single or batched gets. A wave can use only
//! the frontier supplied by the verified reader. The graph, audit path and
//! expected answer are deliberately absent from this source.

mod batch;
mod meter;
#[cfg(test)]
mod tests;
pub(super) mod wire;

use std::collections::BTreeMap;
use std::future::poll_fn;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::task::Poll;

use collective_fs::draft::reader::{PageSource, ReadError as FsError};
use collective_host::{Host, ReadError};
use collective_object::{Cid, ObjectBounds, ObjectRef};
use collective_runtime::{CancellationToken, DurationNs, Either, select_biased};
use collective_sim::{FaultCallContext, HostContext};

use super::{Answer, CACHE, Error, Op, RETRIES};
use crate::filesystem::Lookup;
use crate::filesystem::corpus::{combined, graph::Profile};
use crate::read_sim::host_with_transport;

const RAW_LIMIT: usize = ObjectBounds::DRAFT_DEFAULT.max_raw_object_bytes;
pub(super) const MAX_WIDTH: usize = 4;
// Each admitted object can cost at most one full request and response at
// a time, even when a failed batch falls back to concurrent single gets.
pub(super) const IN_FLIGHT_BYTES: usize = MAX_WIDTH * (wire::REQUEST_LIMIT + RAW_LIMIT);
// One extra response worth of headroom for a pending branch while its
// preceding subtree is traversed. Charge actual staged bytes against it.
pub(super) const WORKING_BYTES: usize = (MAX_WIDTH + 1) * RAW_LIMIT;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Schedule {
    Serial,
    Parallel,
    Batch,
}

impl Schedule {
    pub fn width(self) -> usize {
        match self {
            Self::Serial => 1,
            Self::Parallel | Self::Batch => MAX_WIDTH,
        }
    }
}

struct Wave {
    lookups: Vec<Lookup>,
    calls_end: usize,
    receipt: Option<wire::Receipt>,
}

#[derive(Default)]
struct Progress {
    waves: Vec<Wave>,
    consumed: Vec<Cid>,
    completed: Vec<Cid>,
    cancelled: Vec<Cid>,
    peak_working_bytes: usize,
    peak_staged_bytes: usize,
}

/// One visit, with a fresh ledger and cancellation scope for each operation.
pub(super) struct Trial {
    schedule: Schedule,
    collector: Option<Arc<batch::Collector>>,
    pub interrupt: CancellationToken,
    ledger: Arc<Mutex<meter::Ledger>>,
    progress: Mutex<Progress>,
}

impl Trial {
    pub fn new(schedule: Schedule) -> Self {
        Self {
            schedule,
            collector: (schedule == Schedule::Batch).then(Arc::default),
            interrupt: CancellationToken::new(),
            ledger: Arc::default(),
            progress: Mutex::default(),
        }
    }

    pub fn host(&self, ctx: &HostContext) -> Result<Host, Error> {
        let transport = Arc::new(meter::Metered::new(
            ctx,
            &self.ledger,
            self.collector.clone(),
        ));
        host_with_transport(ctx, RETRIES, CACHE, transport)
    }

    fn stop(&self, cancel: &CancellationToken) {
        if !cancel.is_cancelled() {
            self.ledger.lock().expect("page meter poisoned").stop();
            cancel.cancel();
        }
    }

    pub async fn answer(
        &self,
        reader: &Host,
        profile: Profile,
        root: ObjectRef,
        path: &str,
        op: &Op,
        interrupt: bool,
    ) -> Result<Answer, Error> {
        let cancel = CancellationToken::new();
        let source = Pages {
            reader,
            trial: self,
            cancel: &cancel,
            staged: BTreeMap::new(),
        };
        let mut read = pin!(combined::answer_with_pages(
            profile, root, path, op, source, None
        ));
        if interrupt {
            let deadline = pin!(async {
                self.interrupt.cancelled().await;
                reader.clock().sleep(DurationNs::from_millis(1)).await;
            });
            match select_biased(deadline, &mut read).await {
                Either::First(()) => self.stop(&cancel),
                Either::Second(_) => return Err("interruption missed the live read".into()),
            }
        }
        read.await
    }
}

#[derive(Clone)]
struct Pages<'a> {
    reader: &'a Host,
    trial: &'a Trial,
    cancel: &'a CancellationToken,
    staged: BTreeMap<Cid, Arc<[u8]>>,
}

impl PageSource for Pages<'_> {
    type Bytes = Arc<[u8]>;
    type Error = ReadError;

    async fn fetch_page(
        &mut self,
        cid: &Cid,
        ready: &[Cid],
    ) -> Result<Self::Bytes, FsError<ReadError>> {
        self.trial
            .progress
            .lock()
            .expect("page log poisoned")
            .consumed
            .push(cid.clone());
        if let Some(raw) = self.staged.remove(cid) {
            return Ok(raw);
        }
        let buffered: usize = self.staged.values().map(|raw| raw.len()).sum();
        let slots = self
            .trial
            .schedule
            .width()
            .min((WORKING_BYTES - buffered) / RAW_LIMIT);
        // Releasing the demanded page after each wave always leaves a slot.
        assert!(slots > 0);
        let mut group = vec![cid];
        for other in ready {
            if group.len() == slots {
                break;
            }
            if !self.staged.contains_key(other) && !group.contains(&other) {
                if self.trial.schedule == Schedule::Batch && !wire::fits(&group, other) {
                    break;
                }
                group.push(other);
            }
        }

        let reserved = buffered + group.len() * RAW_LIMIT;
        let mut collector = self.trial.collector.as_deref().filter(|_| group.len() > 1);
        if let Some(collector) = collector {
            collector.open(self.reader, &group);
        }
        let mut receipt = None;
        let mut pending: Vec<_> = group
            .iter()
            .enumerate()
            .map(|(i, id)| {
                let fetch = self
                    .reader
                    .fetch_object_bytes_with_cancel(id, self.cancel.clone());
                (i, Box::pin(fetch))
            })
            .collect();
        let mut failed = None;
        let mut completed = Vec::new();
        let mut cancelled = Vec::new();
        let mut results = Vec::new();
        while !pending.is_empty() {
            // Poll in admission order to break simultaneous completions.
            let event = poll_fn(|cx| {
                for (slot, (_, future)) in pending.iter_mut().enumerate() {
                    if let Poll::Ready(result) = future.as_mut().poll(cx) {
                        return Poll::Ready(Either::First((slot, result)));
                    }
                }
                // All currently runnable local lookups have been polled.
                // Close before dispatch so retries can never join this batch.
                if let Some(batch) = collector.take().and_then(batch::Collector::close)
                    && !batch.is_empty()
                {
                    return Poll::Ready(Either::Second(batch));
                }
                Poll::Pending
            })
            .await;
            let (slot, result) = match event {
                Either::First(done) => done,
                Either::Second(batch) => {
                    receipt = batch.send(self.reader, self.cancel).await;
                    continue;
                }
            };
            let (i, _) = pending.remove(slot);
            let id = group[i];
            completed.push(id.clone());
            let (raw, telemetry) = match result {
                Ok(object) => {
                    self.staged.insert(id.clone(), object.raw_bytes.clone());
                    (Some(object.raw_bytes), object.telemetry)
                }
                Err(source) => {
                    let telemetry = *source.telemetry();
                    if matches!(source, ReadError::Cancelled { .. }) {
                        cancelled.push(id.clone());
                    }
                    if failed.is_none() {
                        failed = Some(FsError::Fetch {
                            cid: id.clone(),
                            source,
                        });
                        // Keep polling to account for every interrupted sibling.
                        self.trial.stop(self.cancel);
                    }
                    (None, telemetry)
                }
            };
            results.push((
                i,
                Lookup {
                    cid: id.clone(),
                    raw,
                    telemetry,
                    attempts: 0,
                    failed_calls: 0,
                    request_bytes: 0,
                    reply_bytes: 0,
                },
            ));
        }

        // Local hits or a local failure can finish without a wire dispatch.
        if let Some(undispatched) = collector.and_then(batch::Collector::close) {
            assert!(undispatched.is_empty() || failed.is_some());
        }
        results.sort_unstable_by_key(|(i, _)| *i);
        let mut progress = self.trial.progress.lock().expect("page log poisoned");
        progress.peak_working_bytes = progress.peak_working_bytes.max(reserved);
        let staged = self.staged.values().map(|raw| raw.len()).sum();
        progress.peak_staged_bytes = progress.peak_staged_bytes.max(staged);
        progress.cancelled.extend(cancelled);
        progress.completed.extend(completed);
        progress.waves.push(Wave {
            lookups: results.into_iter().map(|(_, lookup)| lookup).collect(),
            calls_end: self.trial.ledger.lock().expect("page meter poisoned").len(),
            receipt,
        });
        if let Some(error) = failed {
            return Err(error);
        }
        Ok(self.staged.remove(cid).expect("completed demanded page"))
    }
}

/// The physical call ledger stays distinct from logical lookups and from
/// dependent network waves. A local-only barrier contributes zero waves.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Metrics {
    pub schedule: Schedule,
    pub consumed: Vec<Cid>,
    pub completed: Vec<Cid>,
    pub calls: Vec<meter::Call>,
    pub waves: u64,
    pub peak_requests: usize,
    pub peak_objects: usize,
    pub peak_bytes: u64,
    pub peak_working_bytes: usize,
    pub peak_staged_bytes: usize,
    pub cancelled: Vec<Cid>,
    pub verified_remote_bytes: u64,
    pub late_bytes: u64,
}

impl Metrics {
    pub fn publisher_tx(&self) -> u64 {
        self.calls.iter().map(|c| c.publisher_tx).sum()
    }

    pub fn deferred_items(&self) -> u64 {
        self.calls
            .iter()
            .filter_map(|c| c.receipt.as_ref())
            .flat_map(|r| &r.items)
            .filter(|(_, item)| *item == wire::Item::Deferred)
            .count() as u64
    }
}

impl Trial {
    pub fn finish(&self, hooks: &[FaultCallContext]) -> Result<(Vec<Lookup>, Metrics), Error> {
        let ledger = std::mem::take(&mut *self.ledger.lock().expect("page meter poisoned"));
        let progress = std::mem::take(&mut *self.progress.lock().expect("page log poisoned"));
        let (mut calls, late_bytes) = ledger.reconcile(hooks)?;
        let mut lookups = Vec::new();
        let mut start = 0;
        let mut waves = 0;
        for mut group in progress.waves {
            let end = group.calls_end;
            let mut longest = 0;
            for call in &mut calls[start..end] {
                if call.cids.len() > 1 {
                    call.receipt = group.receipt.take();
                    if self.schedule != Schedule::Batch
                        || call.outcome.is_ok() != call.receipt.is_some()
                        || call.receipt.as_ref().is_some_and(|r| {
                            r.encoded_bytes as u64 != call.reply_bytes
                                || r.items.len() != call.cids.len()
                        })
                    {
                        return Err("unexpected or incomplete batch response".into());
                    }
                }
                for cid in &call.cids {
                    let lookup = group
                        .lookups
                        .iter_mut()
                        .find(|l| &l.cid == cid)
                        .ok_or("call outside admitted frontier")?;
                    if lookup.attempts != lookup.failed_calls
                        || (lookup.attempts != 0 && call.cids.len() > 1)
                    {
                        return Err("retried a completed page or issued a second batch".into());
                    }
                    lookup.attempts += 1;
                    if let Some(receipt) = &call.receipt {
                        let (_, item) = receipt
                            .items
                            .iter()
                            .find(|(id, _)| id == cid)
                            .ok_or("batch response outside wire request")?;
                        match item {
                            wire::Item::Raw(n) => lookup.reply_bytes += *n as u64,
                            _ => lookup.failed_calls += 1,
                        }
                    } else {
                        lookup.failed_calls += u64::from(call.outcome.is_err());
                        lookup.reply_bytes += call.reply_bytes;
                    }
                    call.attempt = lookup.attempts;
                    call.wave = waves + call.attempt;
                    longest = longest.max(lookup.attempts);
                }
            }
            if group.receipt.is_some() {
                return Err("unmetered batch response".into());
            }
            waves += longest;
            lookups.extend(group.lookups);
            start = end;
        }
        // At each actual issuance count the calls still outstanding and
        // their eventual wire charges. Never use known object sizes to admit.
        let mut active = Vec::<&meter::Call>::new();
        let mut peak_requests = 0;
        let mut peak_objects = 0;
        let mut peak_bytes = 0;
        for (i, call) in calls.iter().enumerate() {
            active.retain(|c| c.issued_at_end > i);
            active.push(call);
            peak_requests = peak_requests.max(active.len());
            peak_objects = peak_objects.max(active.iter().map(|c| c.cids.len()).sum());
            peak_bytes = peak_bytes.max(
                active
                    .iter()
                    .map(|c| c.request_bytes + c.publisher_tx)
                    .sum(),
            );
        }
        if start != calls.len()
            || peak_objects > self.schedule.width()
            || peak_bytes > IN_FLIGHT_BYTES as u64
            || progress.peak_working_bytes > WORKING_BYTES
            || progress.peak_staged_bytes > progress.peak_working_bytes
        {
            return Err("unaccounted or over-budget page calls".into());
        }
        let verified_remote_bytes = lookups.iter().map(|l| l.telemetry.bytes_fetched).sum();
        Ok((
            lookups,
            Metrics {
                schedule: self.schedule,
                consumed: progress.consumed,
                completed: progress.completed,
                calls,
                waves,
                peak_requests,
                peak_objects,
                peak_bytes,
                peak_working_bytes: progress.peak_working_bytes,
                peak_staged_bytes: progress.peak_staged_bytes,
                cancelled: progress.cancelled,
                verified_remote_bytes,
                late_bytes,
            },
        ))
    }
}
