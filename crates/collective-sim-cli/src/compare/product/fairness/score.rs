//! Rank hosts, not requests. All cohorts use the same community share
//! denominators; normalizing again within a class would hide a hot class.

use std::collections::BTreeMap;

use collective_sim::HostId;

use super::{BITS_NS_PER_BYTE, Error, Json, Measure, Metric, fraction, object, rolling};
use crate::scorecard::{RatioPair, nearest_rank_index};
use crate::stage2::fairness::{Load, Window};

fn pair(p: RatioPair) -> Json {
    Json::Array(vec![Json::uint(p.numerator), Json::uint(p.denominator)])
}

#[derive(Default)]
struct Group {
    members: u64,
    egress: u64,
    ingress: u64,
    contributors: u64,
    idle: u64,
    excluded: BTreeMap<&'static str, u64>,
    shares: Vec<RatioPair>,
    sustained: Vec<RatioPair>,
    minutes: Vec<RatioPair>,
    served: Vec<RatioPair>,
    storage: Vec<RatioPair>,
}

impl Group {
    fn json(&self) -> Json {
        let excluded = ["read_only", "unreachable", "offline", "zero_capacity"].map(|reason| {
            (
                reason,
                Json::uint(self.excluded.get(reason).copied().unwrap_or(0)),
            )
        });
        object([
            ("hosts", Json::uint(self.members)),
            ("eligible", Json::uint(self.contributors)),
            ("eligible_idle", Json::uint(self.idle)),
            ("excluded", object(excluded)),
            ("egress_bytes", Json::uint(self.egress)),
            ("ingress_bytes", Json::uint(self.ingress)),
            (
                "with_qualifying_minute",
                Json::uint(self.minutes.len() as u64),
            ),
        ])
    }
}

#[derive(Default)]
pub(in crate::compare::product) struct Scores {
    all: Group,
    classes: BTreeMap<String, Group>,
}

pub(in crate::compare::product) struct Reading {
    pub checked: u64,
    pub eligible: u64,
    pub raw: Json,
    pub reason: Option<&'static str>,
}

/// Normalize against all eligible physical senders in the same window,
/// including those whose upload line was idle.
pub(in crate::compare::product) struct Contributors {
    capacity: u128,
    egress: u64,
}

impl Contributors {
    pub fn new<'a>(windows: impl Iterator<Item = &'a Window>) -> Result<Self, Error> {
        let mut capacity = 0u128;
        let mut egress = 0u64;
        for window in windows {
            capacity = capacity
                .checked_add(
                    window
                        .capacity_bps_ns
                        .ok_or("missing contributor capacity")?,
                )
                .ok_or("capacity overflow")?;
            egress = egress
                .checked_add(window.egress_bytes)
                .ok_or("egress overflow")?;
        }
        Ok(Self { capacity, egress })
    }

    pub fn share(&self, window: &Window) -> Result<Option<RatioPair>, Error> {
        if self.egress == 0 {
            return Ok(None);
        }
        Ok(Some(fraction(
            self.capacity
                .checked_mul(window.egress_bytes.into())
                .ok_or("share numerator overflow")?,
            window
                .capacity_bps_ns
                .ok_or("missing contributor capacity")?
                .checked_mul(self.egress.into())
                .ok_or("share denominator overflow")?,
        )?))
    }
}

impl Scores {
    pub fn compute(hosts: &[Load]) -> Result<(Self, Json), Error> {
        let contributors = Contributors::new(
            hosts
                .iter()
                .filter(|h| h.exclusion().is_none())
                .map(|h| &h.measured),
        )?;
        let mut scores = Self::default();
        let mut details = Vec::new();
        for (id, h) in hosts.iter().enumerate().filter(|(_, h)| h.slot.honest) {
            h.check_storage(HostId::new(id as u64))?;
            let tx = h.measured.egress_bytes;
            let budget = h.slot.budget_bytes;
            let bps = h.slot.uplink_bps;
            let exclusion = h.exclusion();
            let share = if exclusion.is_none() {
                contributors.share(&h.measured)?
            } else {
                None
            };
            let sustained = h
                .measured
                .capacity_bps_ns
                .filter(|&c| c > 0)
                .map(|c| fraction(u128::from(tx) * BITS_NS_PER_BYTE, c))
                .transpose()?;
            let peak = rolling::peak(&h.activity, bps)?;
            let minute = peak
                .as_ref()
                .map(|p| {
                    fraction(
                        u128::from(p.egress_bytes) * BITS_NS_PER_BYTE,
                        u128::from(bps) * u128::from(p.online_ns),
                    )
                })
                .transpose()?;
            let class = scores.classes.entry(h.slot.cohort.clone()).or_default();
            if h.ingress_bytes > 0 {
                class.served.push(RatioPair::new(tx, h.ingress_bytes));
            }
            for group in [&mut scores.all, class] {
                group.members += 1;
                group.egress = group.egress.checked_add(tx).ok_or("sender overflow")?;
                group.ingress = group
                    .ingress
                    .checked_add(h.ingress_bytes)
                    .ok_or("receiver overflow")?;
                if let Some(reason) = exclusion {
                    *group.excluded.entry(reason).or_default() += 1;
                } else {
                    group.contributors += 1;
                    group.idle += u64::from(tx == 0);
                    group.shares.extend(share);
                }
                group.sustained.extend(sustained);
                group.minutes.extend(minute);
                if budget > 0 {
                    group
                        .storage
                        .push(RatioPair::new(h.activity.peak_durable_bytes, budget));
                }
            }
            details.push(object([
                ("host", Json::uint(id as u64)),
                ("eligibility", Json::string(exclusion.unwrap_or("eligible"))),
                ("capacity_adjusted_share", share.map_or(Json::Null, pair)),
                (
                    "live_headroom_bytes",
                    Json::uint(budget - h.activity.peak_live_bytes),
                ),
                (
                    "durable_headroom_bytes",
                    Json::uint(budget - h.activity.peak_durable_bytes),
                ),
                (
                    "peak_minute",
                    peak.map_or(Json::Null, |p| {
                        object([
                            ("start_ns", Json::uint(p.start_ns)),
                            ("online_ns", Json::uint(p.online_ns)),
                            ("egress_bytes", Json::uint(p.egress_bytes)),
                        ])
                    }),
                ),
            ]));
        }
        let diagnostics = object([
            (
                "eligible_capacity_bps_ns",
                Json::uint128(contributors.capacity),
            ),
            ("eligible_egress_bytes", Json::uint(contributors.egress)),
            ("community", scores.all.json()),
            (
                "cohorts",
                Json::Object(
                    scores
                        .classes
                        .iter()
                        .map(|(k, v)| (k.clone(), v.json()))
                        .collect(),
                ),
            ),
            ("per_host", Json::Array(details)),
        ]);
        Ok((scores, diagnostics))
    }

    pub fn read(&self, metric: &Metric) -> Result<Reading, Error> {
        self.measure(
            Measure::named(metric.name)?,
            metric.cohort,
            metric.percentile,
        )
    }

    pub(super) fn measure(
        &self,
        measure: Measure,
        cohort: Option<&str>,
        percentile: Option<u8>,
    ) -> Result<Reading, Error> {
        let group = match cohort {
            None => &self.all,
            Some(name) => self.classes.get(name).ok_or("missing fairness cohort")?,
        };
        let checked = group.members;
        let (values, empty) = match measure {
            Measure::Bill => {
                return Ok(Reading {
                    checked,
                    eligible: checked,
                    raw: Json::uint(group.egress),
                    reason: None,
                });
            }
            Measure::Share => (&group.shares, "no_eligible_contributors"),
            Measure::Sustained => (&group.sustained, "no_online_capacity"),
            Measure::Minute => (&group.minutes, "no_qualifying_minute"),
            Measure::Serve => (&group.served, "no_consumers"),
            Measure::Storage => (&group.storage, "no_storage_budget"),
        };
        let eligible = if measure == Measure::Share {
            group.contributors
        } else {
            values.len() as u64
        };
        let reason = if eligible == 0 {
            Some(empty)
        } else if values.is_empty()
            || matches!(measure, Measure::Sustained | Measure::Minute)
                && values.iter().all(|p| p.numerator == 0)
        {
            Some("no_egress")
        } else {
            None
        };
        let raw = if reason.is_some() {
            pair(RatioPair::new(0, 0))
        } else {
            let mut ranked = values.clone();
            ranked.sort_unstable_by(|a, b| a.cmp_valid(*b));
            pair(ranked[nearest_rank_index(ranked.len(), percentile.unwrap_or(100))])
        };
        Ok(Reading {
            checked,
            eligible,
            raw,
            reason,
        })
    }
}
