//! Exact rolling utilization over the sender FIFO, not a series of buckets.

use collective_runtime::{DurationNs, InstantNs};
use collective_sim::{HostActivity, UploadSpan, serialization_delay_ns, serialized_bytes_in};

use super::{BITS_NS_PER_BYTE, Error, gcd};
use crate::scorecard::{NANOS_PER_SEC, RatioPair};
use crate::stage2::fairness::Window;

const MINUTE: u64 = 60 * NANOS_PER_SEC;
const MIN_ONLINE: u64 = 30 * NANOS_PER_SEC;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Peak {
    pub start_ns: u64,
    pub online_ns: u64,
    pub egress_bytes: u64,
}

/// Between consecutive changes at either edge, online time is affine and
/// each edge is idle or advancing at the same fixed serialization rate.
/// After one whole-byte period, numerator and denominator therefore change
/// by fixed amounts. For each phase their ratio is monotone: only the first
/// and last period can win. Within those, check both sides of every byte
/// tick (at most three ticks per period on the calibrated access links).
pub(super) fn peak(activity: &HostActivity, bps: u64) -> Result<Option<Peak>, Error> {
    let warm = activity.start.as_nanos();
    let end = activity.end.as_nanos();
    if bps == 0 || end.saturating_sub(warm) < MINUTE {
        return Ok(None);
    }
    let last = end - MINUTE;
    let mut cuts = vec![warm, last + 1];
    let mut boundary = |t: u64| {
        for a in [t, t.saturating_sub(MINUTE)] {
            if (warm..=last).contains(&a) {
                cuts.push(a);
            }
        }
    };
    for period in &activity.online {
        boundary(period.start.as_nanos());
        boundary(period.end.as_nanos());
    }
    let mut prefix = Vec::with_capacity(activity.uploads.len());
    let mut total = 0u64;
    for span in &activity.uploads {
        let start = span.start.as_nanos();
        let finish = start
            .checked_add(serialization_delay_ns(span.bytes, bps).as_nanos())
            .ok_or("upload end overflow")?;
        boundary(start);
        boundary(finish);
        prefix.push(total);
        total = total.checked_add(span.bytes).ok_or("upload overflow")?;
    }
    cuts.sort_unstable();
    cuts.dedup();

    let online = |a| {
        Window::online_ns(
            activity,
            InstantNs::from_nanos(a),
            InstantNs::from_nanos(a + MINUTE),
        )
    };
    let index = |t| {
        activity
            .uploads
            .partition_point(|s| s.start.as_nanos() <= t)
            .checked_sub(1)
    };
    let progress = |span: &UploadSpan, t| {
        serialized_bytes_in(
            DurationNs::from_nanos(t - span.start.as_nanos()),
            bps,
            span.bytes,
        )
    };
    let sent = |t| index(t).map_or(0, |i| prefix[i] + progress(&activity.uploads[i], t));
    let mut best: Option<Peak> = None;
    let mut visit = |a| {
        let online_ns = online(a);
        let egress_bytes = sent(a + MINUTE) - sent(a);
        let rate = RatioPair::new(egress_bytes, online_ns);
        if best.as_ref().is_none_or(|old| {
            rate.cmp_valid(RatioPair::new(old.egress_bytes, old.online_ns))
                .then_with(|| old.start_ns.cmp(&a))
                .is_gt()
        }) {
            best = Some(Peak {
                start_ns: a,
                online_ns,
                egress_bytes,
            });
        }
    };
    let mut scan = |lo, hi| {
        visit(lo);
        visit(hi);
        for shift in [0, MINUTE] {
            let Some(i) = index(lo + shift) else { continue };
            let span = &activity.uploads[i];
            for n in progress(span, lo + shift)..progress(span, hi + shift) {
                let tick =
                    span.start.as_nanos() + serialization_delay_ns(n + 1, bps).as_nanos() - shift;
                visit(tick - 1);
                visit(tick);
            }
        }
    };
    let period = u64::try_from(BITS_NS_PER_BYTE / gcd(BITS_NS_PER_BYTE, bps.into()))?;
    for pair in cuts.windows(2) {
        let (mut lo, mut hi) = (pair[0], pair[1] - 1);
        let (left, right) = (online(lo), online(hi));
        if left.max(right) < MIN_ONLINE {
            continue;
        }
        // A crossing inside the interval has slope exactly +1 or -1.
        lo += MIN_ONLINE.saturating_sub(left);
        hi -= MIN_ONLINE.saturating_sub(right);
        if hi - lo < 2 * period {
            scan(lo, hi);
        } else {
            scan(lo, lo + period - 1);
            scan(hi + 1 - period, hi);
        }
    }
    Ok(best)
}
