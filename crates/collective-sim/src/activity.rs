//! Optional physical-host observations. No timers, trace events or references
//! back to a simulator, handler or task.

use std::ops::Range;

use collective_runtime::InstantNs;

/// Activity between two driver snapshots, including across boot generations.
#[derive(Debug, PartialEq, Eq)]
pub struct HostActivity {
    pub start: InstantNs,
    pub end: InstantNs,
    /// Disjoint periods in `Running`, independent of inbound reachability.
    pub online: Vec<Range<InstantNs>>,
    /// Sender access-link serialization only, not downlink or circuit traffic.
    pub uploads: Vec<UploadSpan>,
    pub peak_live_bytes: u64,
    pub peak_durable_bytes: u64,
    /// A truncated observation is not evidence of an idle host.
    pub truncated: bool,
}

/// A run of serialized bytes at the host's fixed uplink rate. A partial
/// transmission retains its original start (possibly before capture) and
/// only the bytes serialized by cancellation or the closing snapshot.
/// Subtract [`crate::serialized_bytes_in`] at the two cuts, not a fraction
/// of the run's length. Unlimited links commit all bytes at `start`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UploadSpan {
    pub start: InstantNs,
    pub bytes: u64,
}

pub(crate) struct UsagePeaks {
    pub live: u64,
    pub durable: u64,
}

pub(crate) struct UplinkCapture {
    start: InstantNs,
    online_since: Option<InstantNs>,
    online: Vec<Range<InstantNs>>,
    uploads: Vec<UploadSpan>,
    bps: u64,
    limit: usize,
    truncated: bool,
}

impl UplinkCapture {
    pub(crate) fn new(start: InstantNs, running: bool, bps: u64, limit: usize) -> Self {
        Self {
            start,
            online_since: running.then_some(start),
            online: Vec::new(),
            uploads: Vec::new(),
            bps,
            limit,
            truncated: false,
        }
    }

    fn has_room(&mut self) -> bool {
        self.truncated |= self.online.len() + self.uploads.len() >= self.limit;
        !self.truncated
    }

    pub(crate) fn set_online(&mut self, now: InstantNs, running: bool) {
        if running {
            self.online_since.get_or_insert(now);
        } else if let Some(start) = self.online_since.take()
            && start < now
        {
            if let Some(last) = self.online.last_mut()
                && last.end == start
            {
                last.end = now;
            } else if self.has_room() {
                self.online.push(start..now);
            }
        }
    }

    pub(crate) fn sent(&mut self, start: InstantNs, bytes: u64) {
        if bytes == 0 {
            return;
        }
        // A FIFO restarts integer rounding at each frame. Merge only when
        // the preceding frame ends on an exact byte and nanosecond boundary.
        if let Some(last) = self.uploads.last_mut() {
            let elapsed = start.saturating_duration_since(last.start).as_nanos();
            let contiguous = if self.bps == 0 {
                start == last.start
            } else {
                u128::from(elapsed) * u128::from(self.bps) == u128::from(last.bytes) * 8_000_000_000
            };
            if contiguous && let Some(total) = last.bytes.checked_add(bytes) {
                last.bytes = total;
                return;
            }
        }
        if self.has_room() {
            self.uploads.push(UploadSpan { start, bytes });
        }
    }

    pub(crate) fn finish(mut self, end: InstantNs, peaks: UsagePeaks) -> HostActivity {
        self.set_online(end, false);
        HostActivity {
            start: self.start,
            end,
            online: self.online,
            uploads: self.uploads,
            peak_live_bytes: peaks.live,
            peak_durable_bytes: peaks.durable,
            truncated: self.truncated,
        }
    }
}
