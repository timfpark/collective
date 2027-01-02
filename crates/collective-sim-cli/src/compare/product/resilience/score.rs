//! Keep the original integer observations beside each paired change. A
//! difference in bytes or ns must never enter a series of multipliers.

use super::{
    BTreeMap, COHORTS, Error, GAP, ISOLATION, Json, LONGEST, Metric, PEAK, RECOVERY, RatioPair,
    SUCCESS, WORST, fixture, fraction, object,
};

/// R1 source, registered component and absolute unit. The fixture schedules
/// one edit, so its individual outcome is also its p50 and p95.
pub(super) const VECTOR: &[(&str, &str, &str)] = &[
    ("opening_speed", "read_success_delta", "rate"),
    ("opening_speed", "ttfp_p50", "ns"),
    ("opening_speed", "ttfp_p95", "ns"),
    ("opening_speed", "ttfp_p99", "ns"),
    ("opening_speed", "read_bandwidth_amplification", "ratio"),
    ("opening_speed", "wire_bytes", "bytes"),
    ("durability", "data_loss_fraction", "rate"),
    ("durability", "recovery_time_ns", "ns"),
    ("durability", "time_below_k2_ns", "ns"),
    ("hosting_cost", "storage_gb_per_useful_gb", "GB/GB"),
    ("hosting_cost", "traffic_gb_per_useful_gb", "GB/GB"),
    ("hosting_cost", "egress_bytes", "bytes"),
    ("hosting_cost", "ingress_bytes", "bytes"),
    ("hosting_cost", "repair_wire_bytes", "bytes"),
    ("edit_cost", "objects_changed", "objects_pre_sharding"),
    ("edit_cost", "bytes_sent_per_edit", "bytes"),
    ("edit_cost", "propagation_duration_ns", "ns"),
    ("fairness", "capacity_share_p10", "ratio"),
    ("fairness", "capacity_share_p50", "ratio"),
    ("fairness", "capacity_share_p90", "ratio"),
    ("fairness", "busiest_capacity_adjusted_share", "ratio"),
    ("fairness", "busiest_uplink_utilization", "rate"),
    ("fairness", "peak_window_uplink_utilization", "rate"),
    ("fairness", "busiest_storage_utilization", "rate"),
];

fn pair(r: RatioPair) -> Json {
    Json::Array(vec![Json::uint(r.numerator), Json::uint(r.denominator)])
}

pub(super) fn ratio(n: u64, d: u64) -> Json {
    if d == 0 {
        Json::Null
    } else {
        pair(RatioPair::new(n, d))
    }
}

/// The unsigned rank and paired-test engine uses 1 + (degraded - clean)
/// internally. Translation preserves order, ties and across-build differences.
/// The report stores both actual fractions and displays signed pp, never the
/// translated value. No relative effect or floor applies to these rows.
pub(in crate::compare::product) fn shift(
    clean: RatioPair,
    degraded: RatioPair,
) -> Result<RatioPair, Error> {
    if clean.numerator > clean.denominator || degraded.numerator > degraded.denominator {
        return Err(GAP.into());
    }
    let a = u128::from(clean.denominator - clean.numerator) * u128::from(degraded.denominator);
    let b = u128::from(degraded.numerator) * u128::from(clean.denominator);
    fraction(
        a.checked_add(b).ok_or(GAP)?,
        u128::from(clean.denominator) * u128::from(degraded.denominator),
    )
}

pub(in crate::compare::product) fn points(shifted: RatioPair) -> f64 {
    let diff = i128::from(shifted.numerator) - i128::from(shifted.denominator);
    (100 * diff) as f64 / shifted.denominator as f64
}

#[derive(Default)]
pub(super) struct Host {
    pub honest: bool,
    pub attempts: u64,
    pub verified: u64,
    pub online_ns: u64,
    pub departed: bool,
    pub longest_isolation_ns: u64,
    pub longest_hold_ns: Option<u64>,
    pub peak: u64,
    pub pending: u64,
}

#[derive(Default)]
pub(super) struct Group {
    pub attempts: u64,
    pub verified: u64,
    hosts: u64,
    online: u64,
    sleeping: u64,
    departed: u64,
    isolated: u64,
    with_hold: u64,
    longest: Option<u64>,
    peak: u64,
    pending: u64,
}

impl Group {
    fn add(&mut self, host: &Host) {
        if !host.honest {
            return;
        }
        self.hosts += 1;
        self.attempts += host.attempts;
        self.verified += host.verified;
        self.departed += u64::from(host.departed);
        if host.online_ns == 0 {
            self.sleeping += u64::from(!host.departed);
            return;
        }
        self.online += 1;
        self.isolated += u64::from(host.longest_isolation_ns > fixture::ISOLATION_WINDOW);
        self.with_hold += u64::from(host.longest_hold_ns.is_some());
        self.longest = self.longest.max(host.longest_hold_ns);
        self.peak = self.peak.max(host.peak);
        self.pending += host.pending;
    }

    fn success(&self) -> RatioPair {
        RatioPair::new(self.verified, self.attempts)
    }

    fn delta(&self, clean: &Self) -> Result<Option<RatioPair>, Error> {
        (clean.attempts != 0 && self.attempts != 0)
            .then(|| shift(clean.success(), self.success()))
            .transpose()
    }

    fn json(&self, clean: &Self) -> Result<Json, Error> {
        let reason = if clean.attempts == 0 {
            Json::string("no_eligible_control_reads")
        } else if self.attempts == 0 {
            Json::string("no_eligible_reads")
        } else {
            Json::Null
        };
        Ok(object([
            ("attempts", Json::uint(self.attempts)),
            ("verified", Json::uint(self.verified)),
            (SUCCESS, ratio(self.verified, self.attempts)),
            (
                "read_success_delta_pp",
                Json::opt_float(self.delta(clean)?.map(points)),
            ),
            ("delta_unavailable", reason),
            ("honest_hosts", Json::uint(self.hosts)),
            ("departed", Json::uint(self.departed)),
            ("sleeping_throughout", Json::uint(self.sleeping)),
            ("online", Json::uint(self.online)),
            ("isolated", Json::uint(self.isolated)),
            (ISOLATION, ratio(self.isolated, self.online)),
            (
                "isolation_unavailable",
                if self.online == 0 {
                    Json::string("no_online_hosts")
                } else {
                    Json::Null
                },
            ),
            ("hosts_with_holds", Json::uint(self.with_hold)),
            ("max_observed_hold_ns", Json::opt_uint(self.longest)),
            ("censored_at_end", Json::uint(self.pending)),
            (
                PEAK,
                Json::opt_uint((self.online != 0).then_some(self.peak)),
            ),
        ]))
    }
}

pub(super) struct Arm {
    pub trace: String,
    pub safety: Json,
    pub all: Group,
    pub cohorts: BTreeMap<&'static str, Group>,
    pub recovered: bool,
    pub corpus: u128,
    pub wire: u128,
    pub values: BTreeMap<&'static str, Json>,
}

impl Arm {
    pub fn add(&mut self, cohort: &str, host: &Host) -> Result<(), Error> {
        self.all.add(host);
        self.cohorts.get_mut(cohort).ok_or(GAP)?.add(host);
        Ok(())
    }

    fn worst(&self, clean: &Self) -> Result<(u64, Option<&'static str>), Error> {
        let mut eligible = 0;
        let mut worst: Option<(&str, RatioPair)> = None;
        for name in COHORTS {
            if let Some(delta) = self.cohorts[name].delta(&clean.cohorts[name])? {
                eligible += 1;
                if worst.is_none_or(|(_, old)| delta.cmp_valid(old).is_lt()) {
                    worst = Some((name, delta));
                }
            }
        }
        Ok((eligible, worst.map(|(name, _)| name)))
    }

    pub fn sample(
        &self,
        clean: &Self,
        metric: &Metric,
        detail: &mut BTreeMap<String, Json>,
    ) -> Result<Json, Error> {
        let group = &self.all;
        let (raw, checked, eligible, completed) = match metric.name {
            SUCCESS => {
                let mut cohorts = BTreeMap::new();
                for name in COHORTS {
                    cohorts.insert(name.into(), self.cohorts[name].json(&clean.cohorts[name])?);
                }
                detail.insert("cohorts".into(), Json::Object(cohorts));
                detail.insert("community".into(), group.json(&clean.all)?);
                detail.insert(
                    "isolation_window_ns".into(),
                    Json::uint(fixture::ISOLATION_WINDOW),
                );
                detail.insert(
                    "lower_traffic_with_fewer_reads".into(),
                    Json::Bool(self.wire < clean.wire && group.verified < clean.all.verified),
                );
                (
                    pair(group.success()),
                    group.attempts,
                    group.attempts,
                    group.verified,
                )
            }
            WORST => {
                let (eligible, worst) = self.worst(clean)?;
                detail.insert("cohort".into(), worst.map_or(Json::Null, Json::string));
                let raw = worst.map_or(Json::Null, |name| {
                    Json::Array(vec![
                        pair(clean.cohorts[name].success()),
                        pair(self.cohorts[name].success()),
                    ])
                });
                (raw, COHORTS.len() as u64, eligible, eligible)
            }
            ISOLATION => (
                ratio(group.isolated, group.online),
                group.hosts,
                group.online,
                group.online,
            ),
            LONGEST => {
                detail.insert("censored_at_end".into(), Json::uint(group.pending));
                (
                    Json::opt_uint(group.longest),
                    group.hosts,
                    group.with_hold,
                    group.with_hold,
                )
            }
            PEAK => (
                Json::opt_uint((group.online != 0).then_some(group.peak)),
                group.hosts,
                group.online,
                group.online,
            ),
            RECOVERY => (
                ratio(u64::from(self.recovered), 1),
                1,
                1,
                u64::from(self.recovered),
            ),
            name => {
                let &(dimension, _, unit) =
                    VECTOR.iter().find(|(_, key, _)| *key == name).ok_or(GAP)?;
                detail.insert("dimension".into(), Json::string(dimension));
                let a = clean.values.get(name).ok_or(GAP)?;
                let b = self.values.get(name).ok_or(GAP)?;
                let (raw, eligible, completed) = change(name, unit, a, b, detail)?;
                (raw, 1, eligible, completed)
            }
        };
        Ok(object([
            ("raw", raw),
            ("checked", Json::uint(checked)),
            ("eligible", Json::uint(eligible)),
            ("completed", Json::uint(completed)),
            ("trace_fingerprint", Json::string(&self.trace)),
            ("safety", self.safety.clone()),
        ]))
    }
}

fn cost(value: &Json) -> Result<RatioPair, Error> {
    if let Some(n) = value.as_u64() {
        return Ok(RatioPair::new(n, 1));
    }
    let [n, d] = value.as_array().ok_or(GAP)? else {
        return Err(GAP.into());
    };
    fraction(n.as_u128().ok_or(GAP)?, d.as_u128().ok_or(GAP)?)
}

fn change(
    name: &str,
    unit: &str,
    clean: &Json,
    degraded: &Json,
    detail: &mut BTreeMap<String, Json>,
) -> Result<(Json, u64, u64), Error> {
    detail.insert("clean".into(), clean.clone());
    detail.insert("degraded".into(), degraded.clone());
    detail.insert("absolute_unit".into(), Json::string(unit));
    if clean.is_null() || degraded.is_null() {
        if !degraded.is_null() {
            detail.insert("degradation".into(), Json::string("unavailable"));
            detail.insert("reason".into(), Json::string("control_unavailable"));
            return Ok((Json::Null, 0, 0));
        }
        let failure = match name {
            "ttfp_p50" | "ttfp_p95" | "ttfp_p99" => Some("insufficient_completions"),
            "recovery_time_ns" | "time_below_k2_ns" => Some("repair_deadline_missed"),
            "objects_changed" | "bytes_sent_per_edit" | "propagation_duration_ns" => {
                Some("edit_incomplete")
            }
            _ => None,
        };
        detail.insert(
            "degradation".into(),
            Json::string(if failure.is_some() {
                "FAILED"
            } else {
                "unavailable"
            }),
        );
        detail.insert(
            "reason".into(),
            Json::string(failure.unwrap_or("empty_denominator")),
        );
        return Ok((Json::Null, u64::from(failure.is_some()), 0));
    }
    if unit == "rate" {
        detail.insert("degradation".into(), Json::string("percentage_points"));
        return Ok((Json::Array(vec![clean.clone(), degraded.clone()]), 1, 1));
    }
    let a = cost(clean)?;
    let b = cost(degraded)?;
    if a.numerator == 0 {
        detail.insert("degradation".into(), Json::string("absolute_difference"));
        detail.insert("reason".into(), Json::string("zero_control"));
        detail.insert("difference".into(), degraded.clone());
        return Ok((Json::Null, 0, 0));
    }
    let multiplier = fraction(
        u128::from(b.numerator) * u128::from(a.denominator),
        u128::from(b.denominator) * u128::from(a.numerator),
    )?;
    detail.insert("degradation".into(), Json::string("multiplier"));
    Ok((pair(multiplier), 1, 1))
}
