//! Compare occupancy, not transmission lengths or end-of-run snapshots.
//! The nth copy of a CID costs its raw length whenever at least n distinct
//! disks hold it. A different disk can fill that slot without changing cost.

use std::collections::{BTreeMap, BTreeSet};

use collective_object::Cid;
use collective_sim::HostId;

use super::{Error, Json, Replay, count, object};
use crate::json::JsonNumber;
use crate::stage2::replicas::Moment;
use crate::traffic::repair::{Event, Signal, report::intent_label};

fn signed(n: i128) -> Result<Json, Error> {
    Ok(Json::Number(JsonNumber::Int(n.try_into()?)))
}

type Local<'a> = (u64, HostId, &'a Cid, Signal);

fn local(run: &Replay) -> impl Iterator<Item = Local<'_>> {
    let log = run.ledger.repairs.as_ref().expect("checked repair log");
    log.events.iter().filter_map(|event| match event {
        Event::Local(host, ns, _, cid, signal @ (Signal::Probed { .. } | Signal::Pull(_))) => {
            Some((*ns, *host, cid, *signal))
        }
        _ => None,
    })
}

/// Chronological divergence includes a negative observation that caused
/// no pull. It need not be the cause of the first different disk charge.
fn first_local(a: &Replay, b: &Replay, slots: &BTreeMap<&Cid, usize>) -> Json {
    let render = |(ns, host, cid, signal): Local<'_>| {
        object([
            ("at_ns", Json::uint(ns)),
            ("host", Json::uint(host.as_u64())),
            ("object", count(slots[cid])),
            (
                "event",
                match signal {
                    Signal::Probed { present, complete } => {
                        object([("present", count(present)), ("complete", count(complete))])
                    }
                    Signal::Pull(intent) => Json::string(intent_label(intent)),
                    _ => unreachable!("filtered reconciler events"),
                },
            ),
        ])
    };
    let (mut left, mut right) = (local(a), local(b));
    loop {
        let (x, y) = (left.next(), right.next());
        if x != y {
            return object([
                ("control", x.map_or(Json::Null, render)),
                ("candidate", y.map_or(Json::Null, render)),
            ]);
        }
        if x.is_none() {
            return Json::Null;
        }
    }
}

#[derive(Clone, Copy)]
struct Edge {
    moment: Moment,
    host: HostId,
    gain: bool,
}

impl Edge {
    fn explain(self, run: &Replay, cid: &Cid) -> Json {
        let placement = run.work.pulls.iter().zip(&run.score.rows).find(|(p, row)| {
            p.host == self.host && &p.cid == cid && row.flush == Some(self.moment)
        });
        let evidence = if let Some((p, row)) = placement {
            object([
                (
                    "observation",
                    p.observed.as_ref().map_or(Json::Null, |o| {
                        object([
                            ("at_ns", Json::uint(o.at_ns)),
                            ("present", count(o.present)),
                            ("complete", count(o.complete)),
                        ])
                    }),
                ),
                ("decision_ns", Json::uint(p.decision.0)),
                ("intent", Json::string(intent_label(p.intent))),
                ("class", Json::string(row.class)),
                ("durable_at_decision", count(row.copies)),
                ("accessible_at_decision", count(row.accessible)),
                (
                    "unseen",
                    Json::Object(
                        row.unseen
                            .iter()
                            .map(|(&k, &v)| (k.to_owned(), count(v)))
                            .collect(),
                    ),
                ),
                ("overlap", Json::Bool(row.overlap)),
                ("unresolved", Json::Bool(row.unresolved)),
                ("transfer_attempts", count(p.transfers.len())),
                ("verified_ns", Json::opt_uint(p.verified.map(|at| at.0))),
                ("staged_ns", Json::opt_uint(p.staged.map(|at| at.0))),
                ("flushed_ns", Json::uint(self.moment.0)),
            ])
        } else if run.replicas.departed.get(&self.host) == Some(&self.moment) {
            Json::string("departure")
        } else {
            Json::string("unaccounted")
        };
        object([
            ("at_ns", Json::uint(self.moment.0)),
            ("host", Json::uint(self.host.as_u64())),
            ("gain", Json::Bool(self.gain)),
            ("evidence", evidence),
        ])
    }
}

type Edges = [Option<Edge>; 2];
type Layers = BTreeMap<(usize, usize), BTreeMap<u64, Edges>>;

/// The other run made the same transition later. A reversal in the first
/// run (for example, a disk leaving) is temporary, not a matched flush.
fn timing_only(open: Edges, close: Edges) -> bool {
    open.into_iter()
        .zip(close.into_iter().rev())
        .any(|(a, b)| a.zip(b).is_some_and(|(a, b)| a.gain == b.gain))
}

fn layers(runs: [&Replay; 2], slots: &BTreeMap<&Cid, usize>) -> Layers {
    let mut layers = Layers::new();
    for (side, run) in runs.iter().enumerate() {
        let mut copies = vec![BTreeSet::new(); slots.len()];
        for (&(moment, host, ref cid), holding) in &run.replicas.changes {
            let slot = slots[cid];
            let disks = &mut copies[slot];
            let before = disks.len();
            let gain = holding.is_some();
            if gain {
                disks.insert(host);
            } else {
                disks.remove(&host);
            }
            if disks.len() == before {
                continue; // Sleep, wake and pin changes do not move stored bytes.
            }
            let rank = before.max(disks.len());
            let times = layers.entry((slot, rank)).or_default();
            let edge = &mut times.entry(moment.0).or_default()[side];
            // Two opposite transitions at one instant buy no residence.
            *edge = edge.is_none().then_some(Edge { moment, host, gain });
        }
    }
    layers
}

#[derive(Default)]
struct Changes {
    timing: i128,
    temporary: i128,
    persistent_surplus: i128,
    persistent_shortfall: i128,
    metadata: i128,
    first: BTreeMap<&'static str, (u64, Json)>,
}

impl Changes {
    fn copies(&mut self, runs: [&Replay; 2], slots: &BTreeMap<&Cid, usize>) -> Result<(), Error> {
        let timeline = &runs[0].result.stage2.storage_timeline;
        let k = runs[0].result.stage2.replication.k_target;
        let objects: Vec<_> = runs[0].replicas.sizes.iter().collect();
        for ((slot, rank), times) in layers(runs, slots) {
            let (cid, &bytes) = objects[slot];
            let mut present = [false; 2];
            let mut steps = times
                .into_iter()
                .filter(|(_, e)| e.iter().any(Option::is_some))
                .peekable();
            while let Some((at, edges)) = steps.next() {
                for (side, edge) in edges.iter().enumerate() {
                    if let Some(edge) = edge {
                        present[side] = edge.gain;
                    }
                }
                let start = at.max(timeline.t_warm_ns);
                let stop = steps.peek().map_or(timeline.t_end_ns, |p| p.0);
                if start >= stop || present[0] == present[1] {
                    continue;
                }
                let sign = if present[1] { 1 } else { -1 };
                let cost = sign * i128::from(bytes) * i128::from(stop - start);
                let next = steps.peek().map(|p| p.1);
                let kind = match next {
                    None if rank > k => {
                        self.persistent_surplus += cost;
                        "persistent_surplus"
                    }
                    None => {
                        self.persistent_shortfall += cost;
                        "persistent_shortfall"
                    }
                    Some(end) if timing_only(edges, end) => {
                        self.timing += cost;
                        "timing_only"
                    }
                    Some(_) => {
                        self.temporary += cost;
                        "temporary"
                    }
                };
                if self.first.get(kind).is_none_or(|(t, _)| at < *t) {
                    let explain = |e: Edges| {
                        object([
                            (
                                "control",
                                e[0].map_or(Json::Null, |x| x.explain(runs[0], cid)),
                            ),
                            (
                                "candidate",
                                e[1].map_or(Json::Null, |x| x.explain(runs[1], cid)),
                            ),
                        ])
                    };
                    self.first.insert(
                        kind,
                        (
                            at,
                            object([
                                ("kind", Json::string(kind)),
                                ("at_ns", Json::uint(at)),
                                ("object", count(slot)),
                                ("copy_rank", count(rank)),
                                ("raw_bytes", Json::uint(bytes)),
                                ("start_ns", Json::uint(start)),
                                ("end_ns", Json::uint(stop)),
                                ("delta_byte_ns", signed(cost)?),
                                ("opening", explain(edges)),
                                ("closing", next.map_or(Json::Null, explain)),
                            ]),
                        ),
                    );
                }
            }
        }
        Ok(())
    }

    fn metadata(&mut self, runs: [&Replay; 2]) -> Result<(), Error> {
        let mut points = BTreeMap::<u64, [Option<u64>; 2]>::new();
        for (side, run) in runs.iter().enumerate() {
            let mut previous = None;
            for sample in &run.result.stage2.storage_timeline.samples {
                let bytes = sample.total_honest_durable_metadata_bytes;
                if previous.replace(bytes) != Some(bytes) {
                    points.entry(sample.at_ns).or_default()[side] = Some(bytes);
                }
            }
        }
        let time = &runs[0].result.stage2.storage_timeline;
        let mut levels = [0; 2];
        let mut steps = points.into_iter().peekable();
        while let Some((at, updates)) = steps.next() {
            for (level, update) in levels.iter_mut().zip(updates) {
                *level = update.unwrap_or(*level);
            }
            let start = at.max(time.t_warm_ns);
            let stop = steps.peek().map_or(time.t_end_ns, |p| p.0);
            let cost = (i128::from(levels[1]) - i128::from(levels[0]))
                * i128::from(stop.saturating_sub(start));
            self.metadata += cost;
            if cost != 0 && !self.first.contains_key("local_metadata") {
                self.first.insert(
                    "local_metadata",
                    (
                        at,
                        object([
                            ("kind", Json::string("local_metadata")),
                            ("at_ns", Json::uint(at)),
                            ("control_bytes", Json::uint(levels[0])),
                            ("candidate_bytes", Json::uint(levels[1])),
                            ("start_ns", Json::uint(start)),
                            ("end_ns", Json::uint(stop)),
                            ("delta_byte_ns", signed(cost)?),
                        ]),
                    ),
                );
            }
        }
        Ok(())
    }
}

pub(super) fn compare(a: &Replay, b: &Replay) -> Result<Json, Error> {
    let (x, y) = (&a.result.stage2, &b.result.stage2);
    let losses = |r: &Replay| {
        r.result
            .stage2
            .departures
            .iter()
            .map(|d| (d.t_depart_ns, d.deadline_ns, d.departed_hosts.clone()))
            .collect::<Vec<_>>()
    };
    if a.result.seed != b.result.seed
        || a.replicas.sizes != b.replicas.sizes
        || x.editions != y.editions
        || x.sleep_outages != y.sleep_outages
        || losses(a) != losses(b)
        || x.replication.k_target != y.replication.k_target
        || x.storage_timeline.samples.first() != y.storage_timeline.samples.first()
        || x.storage_timeline.t_warm_ns != y.storage_timeline.t_warm_ns
        || x.storage_timeline.t_end_ns != y.storage_timeline.t_end_ns
        || x.storage_timeline.window_u_corpus_byte_ns != y.storage_timeline.window_u_corpus_byte_ns
    {
        return Err("unpaired sensitivity workload or stored objects".into());
    }
    let slots = a
        .replicas
        .sizes
        .keys()
        .enumerate()
        .map(|(i, cid)| (cid, i))
        .collect();
    let mut change = Changes::default();
    change.copies([a, b], &slots)?;
    change.metadata([a, b])?;
    let delta = |a, b| -> Result<i128, Error> { Ok(i128::try_from(b)? - i128::try_from(a)?) };
    let (left, right) = (&a.score.exposure[1], &b.score.exposure[1]);
    let total = delta(left.durable, right.durable)?;
    let objects =
        change.timing + change.temporary + change.persistent_surplus + change.persistent_shortfall;
    let unknown = delta(
        a.storage.measured_charges().unknown,
        b.storage.measured_charges().unknown,
    )?;
    if objects != delta(left.objects, right.objects)?
        || total != objects + change.metadata + unknown
    {
        return Err("paired residence and metadata charges do not explain storage delta".into());
    }
    let mut first: Vec<_> = change.first.into_values().collect();
    first.sort_by_key(|(at, _)| *at);
    Ok(object([
        ("durable_byte_ns", signed(total)?),
        ("timing_only_byte_ns", signed(change.timing)?),
        ("temporary_byte_ns", signed(change.temporary)?),
        (
            "persistent_surplus_byte_ns",
            signed(change.persistent_surplus)?,
        ),
        (
            "persistent_shortfall_byte_ns",
            signed(change.persistent_shortfall)?,
        ),
        ("metadata_byte_ns", signed(change.metadata)?),
        ("unaccounted_byte_ns", signed(unknown)?),
        ("first_observation_or_decision", first_local(a, b, &slots)),
        (
            "first_charges",
            Json::Array(first.into_iter().map(|(_, row)| row).collect()),
        ),
    ]))
}
