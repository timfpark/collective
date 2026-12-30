//! Bounded, barriered waves of ordinary GetObject calls. A wave can use only
//! the frontier supplied by the verified reader. The graph, audit path and
//! expected answer are deliberately absent from this source.

mod meter;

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
pub(super) const MAX_WIDTH: usize = Width::Four as usize;
// One extra response worth of headroom for a pending branch while its
// preceding subtree is traversed. Charge actual staged bytes against it.
pub(super) const WORKING_BYTES: usize = (MAX_WIDTH + 1) * RAW_LIMIT;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Width {
    One = 1,
    Four = 4,
}

struct Wave {
    lookups: Vec<Lookup>,
    calls_end: usize,
}

#[derive(Default)]
struct Progress {
    waves: Vec<Wave>,
    consumed: Vec<Cid>,
    completed: Vec<Cid>,
    cancelled: Vec<Cid>,
    peak_working_bytes: usize,
}

/// One visit, with a fresh ledger and cancellation scope for each operation.
pub(super) struct Trial {
    width: Width,
    pub interrupt: CancellationToken,
    ledger: Arc<Mutex<meter::Ledger>>,
    progress: Mutex<Progress>,
}

impl Trial {
    pub fn new(width: Width) -> Self {
        Self {
            width,
            interrupt: CancellationToken::new(),
            ledger: Arc::default(),
            progress: Mutex::default(),
        }
    }

    pub fn host(&self, ctx: &HostContext) -> Result<Host, Error> {
        let transport = Arc::new(meter::Metered::new(ctx, &self.ledger));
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
        let mut read = pin!(combined::answer_with_pages(profile, root, path, op, source));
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
        let slots = (self.trial.width as usize).min((WORKING_BYTES - buffered) / RAW_LIMIT);
        // Releasing the demanded page after each wave always leaves a slot.
        assert!(slots > 0);
        let mut group = vec![cid];
        for other in ready {
            if group.len() == slots {
                break;
            }
            if !self.staged.contains_key(other) && !group.contains(&other) {
                group.push(other);
            }
        }

        let reserved = buffered + group.len() * RAW_LIMIT;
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
            let (slot, result) = poll_fn(|cx| {
                for (slot, (_, future)) in pending.iter_mut().enumerate() {
                    if let Poll::Ready(result) = future.as_mut().poll(cx) {
                        return Poll::Ready((slot, result));
                    }
                }
                Poll::Pending
            })
            .await;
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

        results.sort_unstable_by_key(|(i, _)| *i);
        let mut progress = self.trial.progress.lock().expect("page log poisoned");
        progress.peak_working_bytes = progress.peak_working_bytes.max(reserved);
        progress.cancelled.extend(cancelled);
        progress.completed.extend(completed);
        progress.waves.push(Wave {
            lookups: results.into_iter().map(|(_, lookup)| lookup).collect(),
            calls_end: self.trial.ledger.lock().expect("page meter poisoned").len(),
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
    pub width: Width,
    pub consumed: Vec<Cid>,
    pub completed: Vec<Cid>,
    pub calls: Vec<meter::Call>,
    pub waves: u64,
    pub peak_requests: usize,
    pub peak_bytes: u64,
    pub peak_working_bytes: usize,
    pub cancelled: Vec<Cid>,
    pub verified_remote_bytes: u64,
    pub late_bytes: u64,
}

impl Trial {
    pub fn finish(
        &self,
        hooks: &[(FaultCallContext, Cid)],
    ) -> Result<(Vec<Lookup>, Metrics), Error> {
        let ledger = std::mem::take(&mut *self.ledger.lock().expect("page meter poisoned"));
        let progress = std::mem::take(&mut *self.progress.lock().expect("page log poisoned"));
        let (mut calls, late_bytes) = ledger.reconcile(hooks)?;
        let mut lookups = Vec::new();
        let mut start = 0;
        let mut waves = 0;
        for mut group in progress.waves {
            let end = group.calls_end;
            let mut longest = 0;
            for (call, (_, cid)) in calls[start..end].iter_mut().zip(&hooks[start..end]) {
                let lookup = group
                    .lookups
                    .iter_mut()
                    .find(|l| &l.cid == cid)
                    .ok_or("call outside admitted frontier")?;
                if lookup.attempts != lookup.failed_calls {
                    return Err("retried a completed page call".into());
                }
                lookup.attempts += 1;
                lookup.failed_calls += u64::from(call.outcome.is_err());
                lookup.request_bytes += call.request_bytes;
                lookup.reply_bytes += call.reply_bytes;
                call.wave = waves + lookup.attempts;
                longest = longest.max(lookup.attempts);
            }
            waves += longest;
            lookups.extend(group.lookups);
            start = end;
        }
        // At each actual issuance count the calls still outstanding and
        // their eventual wire charges. Never use known object sizes to admit.
        let mut active = Vec::<&meter::Call>::new();
        let mut peak_requests = 0;
        let mut peak_bytes = 0;
        for (i, call) in calls.iter().enumerate() {
            active.retain(|c| c.issued_at_end > i);
            active.push(call);
            peak_requests = peak_requests.max(active.len());
            peak_bytes = peak_bytes.max(
                active
                    .iter()
                    .map(|c| c.request_bytes + c.publisher_tx)
                    .sum(),
            );
        }
        if start != calls.len()
            || peak_requests > self.width as usize
            || progress.peak_working_bytes > WORKING_BYTES
        {
            return Err("unaccounted or over-budget page calls".into());
        }
        let verified_remote_bytes = lookups.iter().map(|l| l.telemetry.bytes_fetched).sum();
        Ok((
            lookups,
            Metrics {
                width: self.width,
                consumed: progress.consumed,
                completed: progress.completed,
                calls,
                waves,
                peak_requests,
                peak_bytes,
                peak_working_bytes: progress.peak_working_bytes,
                cancelled: progress.cancelled,
                verified_remote_bytes,
                late_bytes,
            },
        ))
    }
}
