//! Score one retained DAG after shutdown. Independent recovery is a
//! conservative count of sites each with an entire flushed edition. A
//! readable union of partial disks need not supply even one such site.

use super::{Error, Json, Replay, count, fixture::Trial, object};

#[derive(Default)]
pub(super) struct Protection {
    below_two: u64,
    accessible_below_two: u64,
    unavailable: u64,
    lost: u64,
    missed: usize,
    unfilled: usize,
    // One duration from each original loss. None means still open at cutoff.
    repairs: Vec<Option<u64>>,
}

impl Protection {
    pub fn regressions(&self, a: &Self) -> Vec<Json> {
        let slower = self
            .repairs
            .iter()
            .zip(&a.repairs)
            .any(|(new, old)| new.unwrap_or(u64::MAX) > old.unwrap_or(u64::MAX));
        [
            ("independent", self.below_two > a.below_two),
            (
                "accessible_independent",
                self.accessible_below_two > a.accessible_below_two,
            ),
            ("unavailable", self.unavailable > a.unavailable),
            ("lost", self.lost > a.lost),
            ("missed_deadline", self.missed > a.missed),
            ("unfilled", self.unfilled > a.unfilled),
            ("slower_repair", slower),
        ]
        .into_iter()
        .filter(|&(_, worse)| worse)
        .map(|(name, _)| Json::string(name))
        .collect()
    }

    pub fn measure(run: &Replay, trial: &Trial) -> Result<(Self, Json), Error> {
        let stage = &run.result.stage2;
        let mut risk = Self::default();
        let roots: Vec<_> = run.replicas.roots().collect();
        let warm = stage.storage_timeline.t_warm_ns;
        if roots.first().map(|r| r.0) != Some(0)
            || roots.last().map(|r| r.0) != Some(stage.storage_timeline.t_end_ns)
            || stage.departures.len() != trial.manifest.departures.len()
        {
            return Err("incomplete absence timeline".into());
        }
        let mut timeline = Vec::new();
        for &(at, disk, access) in &roots {
            timeline.push(object([
                ("at_ns", Json::uint(at)),
                ("durable", Json::uint(disk.complete_root_copies)),
                ("accessible", Json::uint(access.complete_root_copies)),
                ("independent", Json::uint(disk.independent_root_copies)),
                (
                    "accessible_independent",
                    Json::uint(access.independent_root_copies),
                ),
                ("durable_in_union", Json::Bool(disk.roots_in_union == 1)),
                (
                    "accessible_in_union",
                    Json::Bool(access.roots_in_union == 1),
                ),
            ]));
        }
        for pair in roots.windows(2) {
            let (at, disk, access) = pair[0];
            let dt = pair[1].0.saturating_sub(at.max(warm));
            if disk.independent_root_copies < 2 {
                risk.below_two += dt;
            }
            if access.independent_root_copies < 2 {
                risk.accessible_below_two += dt;
            }
            if disk.roots_in_union == 0 {
                risk.lost += dt;
            }
            if access.roots_in_union == 0 {
                risk.unavailable += dt;
            }
        }

        // Temporary gaps have an access clock, not a durable repair deadline.
        let mut outages = Vec::new();
        let sleeps = trial.manifest.sleep_outages.iter().map(|s| s.sleep_at_ns);
        for start in sleeps.chain(trial.isolation.map(|cut| cut.start_ns)) {
            if !roots.iter().any(|r| r.0 == start) {
                return Err("missing temporary outage boundary".into());
            }
            let restored = roots.iter().find(|(ns, _, access)| {
                *ns >= start && access.complete_root_copies >= stage.replication.k_target as u64
            });
            outages.push(object([
                ("at_ns", Json::uint(start)),
                (
                    "until_accessible_k_ns",
                    Json::opt_uint(restored.map(|r| r.0 - start)),
                ),
            ]));
        }

        let interval = trial
            .manifest
            .replication
            .as_ref()
            .ok_or("missing replication")?
            .reconcile_interval
            .as_nanos();
        let mut losses = Vec::new();
        for wave in &stage.departures {
            let start = wave.t_depart_ns;
            let gaps: Vec<_> = run
                .score
                .opportunities
                .iter()
                .filter(|o| o.trigger == "departure" && o.start.0 == start)
                .collect();
            let late = gaps
                .iter()
                .filter(|o| o.restored.is_some_and(|t| t.0 > wave.deadline_ns))
                .count();
            let open = gaps.iter().filter(|o| o.restored.is_none()).count();
            let no_source = gaps.iter().filter(|o| o.no_source).count();
            risk.missed += late + open;
            risk.unfilled += open;
            let elapsed = if open > 0 {
                None
            } else {
                gaps.iter()
                    .filter_map(|o| o.restored.map(|t| t.0 - start))
                    .max()
            };
            // A departure with no new deficit cannot restart an older clock.
            risk.repairs
                .push(if gaps.is_empty() { Some(0) } else { elapsed });
            let slack = elapsed.map(|ns| (wave.deadline_ns - start).saturating_sub(ns));
            losses.push(object([
                ("at_ns", Json::uint(start)),
                ("deadline_ns", Json::uint(wave.deadline_ns)),
                ("object_deficits", count(gaps.len())),
                (
                    "in_flight_at_loss",
                    count(gaps.iter().map(|o| o.in_flight).sum()),
                ),
                (
                    "first_new_decision_ns",
                    Json::opt_uint(gaps.iter().filter_map(|o| o.first_start_ns).min()),
                ),
                ("restoration_elapsed_ns", Json::opt_uint(elapsed)),
                ("observed_slack_ns", Json::opt_uint(slack)),
                (
                    "one_more_interval_fits",
                    slack.map_or(Json::Null, |ns| Json::Bool(ns >= interval)),
                ),
                ("late", count(late)),
                ("open_at_cutoff", count(open)),
                ("no_source", count(no_source)),
            ]));
        }
        let report = object([
            ("below_two_independent_ns", Json::uint(risk.below_two)),
            (
                "below_two_accessible_independent_ns",
                Json::uint(risk.accessible_below_two),
            ),
            ("unavailable_ns", Json::uint(risk.unavailable)),
            ("lost_ns", Json::uint(risk.lost)),
            ("missed_object_deadlines", count(risk.missed)),
            ("temporary", Json::Array(outages)),
            ("losses", Json::Array(losses)),
            ("complete_copies", Json::Array(timeline)),
        ]);
        Ok((risk, report))
    }
}
