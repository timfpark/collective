//! A repetition is a matched observation on one machine, not a network
//! seed. Never pool checkpoints, offsets, phases or read-ahead policies.

use std::collections::BTreeMap;

use super::super::benchmark::measure::spread;
use super::ledger::Traffic;
use super::score::{Decision, flag};
use super::{
    COLD_NS, EXTRA_NS, Error, Json, MUSIC_RATE, PAIRS, Plan, RSS_EXTRA, SEEK_NS, WARM_NS, field,
    list, number, object, text,
};
use crate::scorecard::{RatioPair, nearest_rank_index, nearest_rank_u64};

pub(super) struct Sample {
    pub pair: u64,
    pub wall: u64,
    pub first: Option<u64>,
    pub window: Option<u64>,
    pub useful: u64,
    pub complete: bool,
    pub traffic: Traffic,
    pub cpu: u64,
    pub peak: u64,
    pub application: u64,
    pub kernel: Option<u64>,
    pub callbacks: u64,
    pub lookups: u64,
    pub reads: u64,
    pub background: u64,
    pub background_wire: u64,
    pub failures: u64,
    pub setup: u64,
    pub join: u64,
    pub attach: Option<u64>,
    pub teardown: u64,
}

impl Sample {
    fn rate(&self) -> Option<u64> {
        (self.useful > 0 && self.wall > 0).then(|| self.useful * 1_000_000_000 / self.wall)
    }

    fn latency(&self) -> Option<u64> {
        match (self.complete, self.useful) {
            (false, _) => None,
            (true, 0) => Some(self.wall),
            (true, _) => self.first,
        }
    }
}

#[derive(Default)]
pub(super) struct Group {
    pub reader: Vec<Sample>,
    pub mount: Vec<Sample>,
}

pub(super) type Groups = BTreeMap<(usize, usize), Group>;

fn distribution(values: &[u64]) -> Json {
    let mut result = spread(values);
    if let Json::Object(map) = &mut result {
        map.insert("p95".into(), Json::opt_uint(nearest_rank_u64(values, 95)));
    }
    result
}

fn summary(samples: &[Sample]) -> Json {
    if samples.is_empty() {
        return Json::Null;
    }
    let dist = |f: fn(&Sample) -> Option<u64>| {
        distribution(&samples.iter().filter_map(f).collect::<Vec<_>>())
    };
    let sum = |f: fn(&Sample) -> u64| samples.iter().map(f).sum::<u64>();
    let wire = sum(|s| s.traffic.wire);
    let useful = sum(|s| s.useful);
    object([
        ("attempts", Json::uint(samples.len() as u64)),
        ("verified", Json::uint(sum(|s| u64::from(s.complete)))),
        ("setup_ns", dist(|s| Some(s.setup))),
        ("join_ns", dist(|s| Some(s.join))),
        ("attach_ns", dist(|s| s.attach)),
        ("teardown_ns", dist(|s| Some(s.teardown))),
        ("elapsed_ns", dist(|s| Some(s.wall))),
        (
            "verified_latency_ns",
            dist(|s| s.complete.then_some(s.wall)),
        ),
        ("first_byte_ns", dist(|s| s.first)),
        ("first_window_ns", dist(|s| s.window)),
        ("useful_bytes_per_second", dist(Sample::rate)),
        ("cpu_us", dist(|s| Some(s.cpu))),
        ("process_peak_rss_bytes", dist(|s| Some(s.peak))),
        ("application_buffer_bytes", dist(|s| Some(s.application))),
        ("kernel_resident_bytes_after_visit", dist(|s| s.kernel)),
        ("userspace_requests", dist(|s| Some(s.callbacks))),
        ("object_lookups", dist(|s| Some(s.lookups))),
        ("fuse_reads", dist(|s| Some(s.reads))),
        ("background_requests", Json::uint(sum(|s| s.background))),
        (
            "background_wire_bytes",
            Json::uint(sum(|s| s.background_wire)),
        ),
        ("source_requests", Json::uint(sum(|s| s.traffic.attempts))),
        (
            "source_requests_per_operation",
            dist(|s| Some(s.traffic.attempts)),
        ),
        ("source_failures", Json::uint(sum(|s| s.failures))),
        (
            "distinct_parts_per_request",
            dist(|s| Some(s.traffic.parts)),
        ),
        (
            "extra_prefetch_requests",
            Json::uint(sum(|s| s.traffic.extra_requests)),
        ),
        (
            "extra_prefetch_wire_bytes",
            Json::uint(sum(|s| s.traffic.extra_wire)),
        ),
        ("useful_bytes", Json::uint(useful)),
        ("modeled_wire_bytes", Json::uint(wire)),
        (
            "modeled_wire_bytes_per_operation",
            dist(|s| Some(s.traffic.wire)),
        ),
        (
            "wire_bytes_per_useful_byte",
            Json::opt_float(RatioPair::new(wire, useful).as_f64()),
        ),
    ])
}

fn signed(mut values: Vec<i128>) -> Json {
    if values.is_empty() {
        return Json::Null;
    }
    values.sort_unstable();
    let at = |p| {
        let v = values[nearest_rank_index(values.len(), p)];
        if v < 0 {
            Json::Number(crate::json::JsonNumber::Int(v as i64))
        } else {
            Json::uint(v as u64)
        }
    };
    object([
        ("min", at(1)),
        ("p50", at(50)),
        ("p95", at(95)),
        ("max", at(100)),
    ])
}

// Useful size is fixed within one operation. Rank by reciprocal time to
// compare the exact rates, including the lower median for an even count.
fn median_time_by_rate(samples: &[Sample]) -> Option<u64> {
    let mut times = samples
        .iter()
        .map(|s| (s.useful > 0 && s.wall > 0).then_some(s.wall))
        .collect::<Option<Vec<_>>>()?;
    times.sort_unstable_by(|a, b| b.cmp(a));
    Some(times[nearest_rank_index(times.len(), 50)])
}

fn exceeds(times: &[i128], limit: u64) -> bool {
    // At n=20 even a missing final sample cannot undo two observed breaches.
    times.iter().filter(|&&t| t > i128::from(limit)).count()
        > PAIRS - 1 - nearest_rank_index(PAIRS, 95)
}

fn read_ahead_effect(off: &Group, on: &Group) -> Json {
    let mut elapsed = Vec::new();
    let mut rates = Vec::new();
    let mut requests = Vec::new();
    let mut wire = Vec::new();
    for (a, b) in off.mount.iter().zip(&on.mount) {
        if a.pair != b.pair || !a.complete || !b.complete {
            continue;
        }
        elapsed.push(i128::from(a.wall) - i128::from(b.wall));
        if let (Some(a), Some(b)) = (a.rate(), b.rate()) {
            rates.push(i128::from(b) - i128::from(a));
        }
        requests.push(i128::from(b.traffic.attempts) - i128::from(a.traffic.attempts));
        wire.push(i128::from(b.traffic.wire) - i128::from(a.traffic.wire));
    }
    object([
        ("elapsed_ns_saved", signed(elapsed)),
        ("bytes_per_second_gained", signed(rates)),
        ("extra_source_requests", signed(requests)),
        ("extra_wire_bytes", signed(wire)),
    ])
}

pub(super) fn summarize(
    plan: &Plan,
    groups: &Groups,
    decision: &mut Decision,
) -> Result<Vec<Json>, Error> {
    let visits = list(field(&plan.document, "trial")?, "visits")?;
    let original = plan.targets.iter().position(|t| t.kind() == "blog_post");
    let mut rows = Vec::new();
    let mut plain = BTreeMap::new();
    for (&(slot, step), group) in groups {
        let visit = &visits[slot];
        let input = &list(visit, "steps")?[step];
        let index = number(input, "request_index")? as usize;
        let kind = plan.targets[index].kind();
        let phase = text(input, "phase")?;
        let cold = matches!(phase, "one_shot" | "cold_list");
        let ahead = flag(visit, "read_ahead")?;
        let key = (number(visit, "target_index")?, phase);
        let effect = if ahead {
            plain
                .get(&key)
                .map_or(Json::Null, |&off| read_ahead_effect(off, group))
        } else {
            plain.insert(key, group);
            Json::Null
        };
        let fault_free = field(visit, "fault")?.is_null() && !flag(visit, "offline")?;
        let mut extra = Vec::new();
        let mut rss = Vec::new();
        let mut saved = Vec::new();
        for (mount, reader) in group.mount.iter().zip(&group.reader) {
            if mount.pair != reader.pair {
                return Err("unmatched trial pair".into());
            }
            let overhead = i128::from(mount.peak) - i128::from(reader.peak);
            rss.push(overhead);
            if overhead > i128::from(RSS_EXTRA) {
                decision.reject("paired resident memory exceeds 96 MiB extra");
            }
            if let (Some(a), Some(b)) = (mount.latency(), reader.latency()) {
                extra.push(i128::from(a) - i128::from(b));
            }
            saved.push(i128::from(reader.lookups) - i128::from(mount.lookups));
            if cold && fault_free && !ahead && mount.traffic.attempts > reader.traffic.attempts {
                decision.reject("additional cold source requests without read-ahead");
            }
        }
        if fault_free {
            let latency = group
                .mount
                .iter()
                .filter(|s| s.complete)
                .filter_map(|s| {
                    if kind == "blog_post" {
                        s.first
                    } else {
                        Some(s.wall)
                    }
                })
                .map(i128::from)
                .collect::<Vec<_>>();
            let limit = match kind {
                "blog_post" | "album_listing" | "first_listing" | "path_hit" | "lookup_miss"
                | "missing_proof" | "missing_file" => Some(COLD_NS),
                "video_boundary" | "video_scattered" => Some(SEEK_NS),
                _ => None,
            };
            if let Some(limit) = limit
                && exceeds(&latency, if cold { limit } else { WARM_NS })
            {
                decision.reject(&format!("p95 latency: {kind}/{phase} at request {index}"));
            }
            if Some(index) == original && phase == "one_shot" && exceeds(&extra, EXTRA_NS) {
                decision.reject("original post paired p95 extra first byte exceeds 50 ms");
            }
            if kind == "music_playback"
                && group.mount.len() == PAIRS
                && group.reader.len() == PAIRS
                && let (Some(mount), Some(reader)) = (
                    median_time_by_rate(&group.mount),
                    median_time_by_rate(&group.reader),
                )
                && (u128::from(mount) * u128::from(MUSIC_RATE)
                    > u128::from(group.mount[0].useful) * 1_000_000_000
                    || mount > reader * 2)
            {
                decision.reject("music median below 8 MiB/s or half the reader");
            }
            if cold && !ahead {
                for s in &group.mount {
                    if (kind == "music_playback" && s.traffic.wire * 10 > 11 * s.useful)
                        || (kind == "music_prefix" && s.traffic.wire > 17 * s.useful)
                        || (matches!(kind, "video_boundary" | "video_scattered")
                            && s.traffic.wire > 33 * s.useful)
                    {
                        decision.reject(&format!(
                            "cold amplification without read-ahead: {kind} at request {index}"
                        ));
                    }
                }
            }
        }
        let round_trips = if phase == "repeat"
            && let Some(warm) = groups.get(&(slot, step - 1))
        {
            signed(
                warm.mount
                    .iter()
                    .zip(&group.mount)
                    .filter(|(a, b)| a.pair == b.pair && a.complete && b.complete)
                    .map(|(a, b)| i128::from(a.callbacks) - i128::from(b.callbacks))
                    .collect(),
            )
        } else {
            Json::Null
        };
        rows.push(object([
            ("visit_index", Json::uint(slot as u64)),
            ("target_index", field(visit, "target_index")?.clone()),
            ("request_index", Json::uint(index as u64)),
            ("operation", Json::string(kind)),
            ("phase", Json::string(phase)),
            ("cache_state", field(input, "cache_state")?.clone()),
            ("read_ahead", Json::Bool(ahead)),
            ("reader", summary(&group.reader)),
            ("mount", summary(&group.mount)),
            ("paired_extra_first_byte_or_latency_ns", signed(extra)),
            ("paired_extra_peak_rss_bytes", signed(rss)),
            ("paired_object_lookups_saved", signed(saved)),
            ("fuse_round_trips_saved_on_repeat", round_trips),
            ("paired_read_ahead_effect", effect),
        ]));
    }
    Ok(rows)
}
