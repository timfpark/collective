//! Driver-only calendar. Minute zero is Monday 00:00; all intervals are
//! half-open. Expand the small recipe once, never tick through idle time.

use std::collections::BTreeSet;
use std::ops::Range;

use collective_runtime::{ChaCha20Rng, ChaCha20RngSource, DeterministicRng};
use collective_sim::{HostId, HostState};
use sha2::{Digest, Sha256};

use super::super::merge_intervals;

pub(super) const HOUR: u64 = 60;
pub(super) const DAY: u64 = 24 * HOUR;
pub(super) const WEEK: u64 = 7 * DAY;
pub(super) const END: u64 = 90 * DAY;
pub(super) const READER: HostId = HostId(0);
pub(super) const PROVIDERS: [HostId; 4] = [HostId(1), HostId(2), HostId(3), HostId(4)];

type Span = (u64, u64);

/// Variant order, then ascending slots, breaks ties before reads. A reboot
/// into sleep must finish both actions before any resumed task can run.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Action {
    Lose(HostId),
    Crash(HostId),
    Restart(HostId),
    Graceful(HostId),
    Sleep(HostId),
    Wake(HostId),
    Cut(HostId, HostId),
    Heal(HostId, HostId),
    CutOneWay(HostId, HostId),
    HealOneWay(HostId, HostId),
    Offer(HostId),
    Withdraw(HostId),
}

/// Unlike the simulator trace, these ordered boundaries must match across
/// profiles. Hash only the action tag, minute and affected slots.
pub(super) fn fingerprint(events: &[(u64, Action)]) -> String {
    let mut hash = Sha256::new();
    for &(minute, action) in events {
        let (tag, host, other) = match action {
            Action::Lose(h) => (0, h, None),
            Action::Crash(h) => (1, h, None),
            Action::Restart(h) => (2, h, None),
            Action::Graceful(h) => (3, h, None),
            Action::Sleep(h) => (4, h, None),
            Action::Wake(h) => (5, h, None),
            Action::Cut(a, b) => (6, a, Some(b)),
            Action::Heal(a, b) => (7, a, Some(b)),
            Action::CutOneWay(a, b) => (8, a, Some(b)),
            Action::HealOneWay(a, b) => (9, a, Some(b)),
            Action::Offer(h) => (10, h, None),
            Action::Withdraw(h) => (11, h, None),
        };
        hash.update([tag]);
        hash.update(minute.to_le_bytes());
        hash.update(host.as_u64().to_le_bytes());
        if let Some(peer) = other {
            hash.update(peer.as_u64().to_le_bytes());
        }
    }
    format!("{:x}", hash.finalize())
}

#[derive(Default)]
pub(super) struct Device {
    pub awake: Vec<Span>,
    pub away: Vec<Span>,
    pub crashes: Vec<Span>,
    pub reboots: BTreeSet<u64>,
    pub lost_at: Option<u64>,
    pub outages: Vec<Span>,
}

pub(super) struct Weekly {
    pub weekdays: &'static [u64],
    pub start: u64,
    pub length: u64,
    pub phase: i64,
    pub jitter: u64,
}

impl Device {
    fn stop(&self, end: u64) -> u64 {
        self.lost_at.unwrap_or(end).min(end)
    }

    /// Shift a whole session, not its duration. Include adjacent weeks so
    /// an offset or overnight session can straddle either end of an era.
    pub(super) fn repeat(&mut self, era: Range<u64>, window: Weekly, rng: &mut ChaCha20Rng) {
        for week in -1..=(END / WEEK) as i64 + 1 {
            for &day in window.weekdays {
                let jitter =
                    rng.gen_range_u64(0, 2 * window.jitter + 1) as i64 - window.jitter as i64;
                let start =
                    week * WEEK as i64 + (day * DAY + window.start) as i64 + window.phase + jitter;
                let end = (start + window.length as i64).min(era.end as i64);
                let start = start.max(era.start as i64);
                if start < end {
                    self.awake.push((start as u64, end as u64));
                }
            }
        }
    }

    pub(super) fn add_irregular_sessions(&mut self, rng: &ChaCha20RngSource) {
        let mut attendance = rng.derive_chacha("irregular/attendance");
        let mut hours = rng.derive_chacha("irregular/hours");
        for day in 0..END / DAY {
            let start = day * DAY + hours.gen_range_u64(0, DAY);
            let duration = hours.gen_range_u64(HOUR, 9 * HOUR);
            if attendance.gen_range_u64(0, 3) != 0 {
                self.awake.push((start, start + duration));
            }
        }
    }

    pub(super) fn power(&mut self, id: HostId, end: u64, events: &mut Vec<(u64, Action)>) {
        let stop = self.stop(end);
        let mut times = BTreeSet::from([0]);
        times.extend(&self.reboots);
        for spans in [&mut self.awake, &mut self.away, &mut self.crashes] {
            *spans = merge_intervals(std::mem::take(spans));
            times.extend(spans.iter().flat_map(|&(a, b)| [a, b]));
        }
        let mut state = HostState::Running;
        for &t in times.range(..stop) {
            let active = |spans: &[Span]| {
                let next = spans.partition_point(|&(_, end)| end <= t);
                spans.get(next).is_some_and(|&(start, _)| start <= t)
            };
            if active(&self.crashes) {
                if state != HostState::Stopped {
                    events.push((t, Action::Crash(id)));
                    state = HostState::Stopped;
                }
                continue;
            }
            if state == HostState::Stopped {
                events.push((t, Action::Restart(id)));
                state = HostState::Running;
            } else if self.reboots.contains(&t) {
                events.push((t, Action::Graceful(id)));
                state = HostState::Running;
            }
            let sleeping = active(&self.away) || !active(&self.awake);
            if sleeping && state == HostState::Running {
                events.push((t, Action::Sleep(id)));
                state = HostState::Sleeping;
            } else if !sleeping && state == HostState::Sleeping {
                events.push((t, Action::Wake(id)));
                state = HostState::Running;
            }
        }
        if stop < end {
            events.push((stop, Action::Lose(id)));
        }
    }
}

pub(super) struct Calendar<const N: usize = { PROVIDERS.len() }> {
    providers: [HostId; N],
    pub devices: [Device; N],
}

impl Default for Calendar {
    fn default() -> Self {
        Self::new(PROVIDERS)
    }
}

impl<const N: usize> Calendar<N> {
    pub fn new(providers: [HostId; N]) -> Self {
        Self {
            providers,
            devices: std::array::from_fn(|_| Device::default()),
        }
    }

    pub fn outage(&mut self, group: &[usize], span: Span) {
        for &slot in group {
            self.devices[slot].outages.push(span);
        }
    }

    pub fn expand(mut self) -> Vec<(u64, Action)> {
        let mut events = Vec::new();
        let reader = Device::default();
        for (i, id) in self.providers.into_iter().enumerate() {
            self.devices[i].power(id, END, &mut events);
            // Union cuts per link, independent of power. Neither endpoint
            // can heal a link still down at the other end.
            let device = &self.devices[i];
            let earlier = self.providers.into_iter().zip(&self.devices[..i]);
            for (peer, other) in std::iter::once((READER, &reader)).chain(earlier) {
                let cuts = device
                    .outages
                    .iter()
                    .chain(&other.outages)
                    .copied()
                    .collect();
                let stop = device.stop(END).min(other.stop(END));
                for (start, end) in merge_intervals(cuts) {
                    if start < end && start < stop {
                        events.push((start, Action::Cut(peer, id)));
                        if end < stop {
                            events.push((end, Action::Heal(peer, id)));
                        }
                    }
                }
            }
        }
        events.sort_unstable();
        events
    }
}

/// Fixed synthetic inputs, shared by both link profiles. These are examples
/// of calendar primitives, not estimates of device populations.
pub(super) fn fixture(source: &ChaCha20RngSource) -> Calendar {
    let rng = source.derive_scope("calendar-v1");
    let mut calendar = Calendar::default();
    let [desktop, laptop, irregular, server] = &mut calendar.devices;
    desktop.repeat(
        0..END,
        Weekly {
            weekdays: &[0, 1, 2, 3, 4],
            start: 8 * HOUR,
            length: 9 * HOUR,
            phase: 0,
            jitter: 0,
        },
        &mut rng.derive_chacha("desktop"),
    );
    desktop.away.push((2 * WEEK, 2 * WEEK + DAY)); // Miss the third Monday.
    desktop
        .awake
        .push((12 * DAY + 10 * HOUR, 12 * DAY + 11 * HOUR));
    desktop.away.push((5 * WEEK, 6 * WEEK));
    desktop.reboots.insert(20 * DAY + 12 * HOUR);

    let change = 45 * DAY;
    for (era, phase, label) in [(0..change, -90, "early"), (change..END, 60, "late")] {
        laptop.repeat(
            era,
            Weekly {
                weekdays: &[0, 1, 2, 3, 4, 5, 6],
                start: 7 * HOUR,
                length: 15 * HOUR,
                phase,
                jitter: 30,
            },
            &mut rng.derive_chacha(&format!("laptop/{label}")),
        );
    }
    laptop
        .crashes
        .push((32 * DAY + 11 * HOUR, 32 * DAY + 15 * HOUR));

    irregular.add_irregular_sessions(&rng);
    server.awake.push((0, END));
    server.lost_at = Some(60 * DAY + 12 * HOUR);
    calendar.outage(&[0, 1], (3 * WEEK + 2 * HOUR, 3 * WEEK + 13 * HOUR));
    calendar.outage(&[1], (3 * WEEK + 11 * HOUR, 3 * WEEK + 18 * HOUR));
    calendar
}
