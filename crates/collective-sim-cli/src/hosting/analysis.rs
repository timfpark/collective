//! Paired finite differences, not a universal price per GB. Estimate on
//! unshared, unchanged editions only. Interactions and validation residuals
//! are diagnostics, never corrections to the coefficients.

use std::collections::BTreeMap;

use crate::scorecard::nearest_rank_index;

use super::{Error, Json, MATRIX, Role, Rows, Sample, object};

const MAX_RELATIVE_ERROR: f64 = 0.05;

#[derive(Clone, Copy)]
enum Metric {
    Storage,
    Initial,
    Background,
    Reads,
}

impl Metric {
    fn value(self, s: Sample) -> f64 {
        match self {
            Self::Storage => s.storage,
            Self::Initial => s.initial as f64,
            Self::Background => s.background as f64,
            Self::Reads => s.reads as f64,
        }
    }

    fn exposure(self, s: Sample) -> f64 {
        match self {
            Self::Reads => s.requested as f64,
            _ => s.logical as f64,
        }
    }
}

#[derive(Debug, PartialEq)]
struct Terms {
    fixed: f64,
    byte: f64,
    object: f64,
    peer: f64,
    hour: f64,
}

impl Terms {
    fn overhead(&self, s: Sample) -> f64 {
        self.fixed + self.object * s.objects as f64 + self.peer * s.peers as f64
    }

    fn fit(rows: &Rows, metric: Metric) -> Result<Self, Error> {
        let base = rows["reference"];
        let delta = |hi, lo| metric.value(hi) - metric.value(lo);
        let exposure = |hi, lo| metric.exposure(hi) - metric.exposure(lo);
        let (small, large) = (rows["bytes_low"], rows["bytes_high"]);
        let (few, many) = (rows["objects_low"], rows["objects_high"]);
        let (low, high) = (rows["peers_low"], rows["peers_high"]);
        let longer = rows["six_hours"];
        if small.objects != base.objects
            || large.objects != base.objects
            || small.logical >= base.logical
            || large.logical <= base.logical
            || few.logical != base.logical
            || many.logical != base.logical
            || few.objects >= base.objects
            || many.objects <= base.objects
            || low.peers >= base.peers
            || high.peers <= base.peers
            || longer.hours <= base.hours
            || exposure(large, small) <= 0.0
        {
            return Err("unmatched hosting calibration axes".into());
        }
        let byte = delta(large, small) / exposure(large, small);
        // Four whole-leaf reads request fewer bytes as the count goes up.
        // Remove that measured exposure before pricing a physical object.
        let object =
            (delta(many, few) - byte * exposure(many, few)) / (many.objects - few.objects) as f64;
        let peer = delta(high, low) / (high.peers - low.peers) as f64;
        let hour = delta(longer, base) / (longer.hours - base.hours) as f64;
        let fixed = metric.value(base)
            - byte * metric.exposure(base)
            - object * base.objects as f64
            - peer * base.peers as f64;
        Ok(Self {
            fixed,
            byte,
            object,
            peer,
            hour,
        })
    }

    fn predict(&self, metric: Metric, s: Sample) -> f64 {
        self.overhead(s) + self.byte * metric.exposure(s) + self.hour * (s.hours as f64 - 1.0)
    }
}

fn spread(values: impl Iterator<Item = f64>) -> Json {
    let mut values: Vec<_> = values.collect();
    let paired = Json::Array(values.iter().copied().map(Json::float).collect());
    values.sort_by(f64::total_cmp);
    object([
        ("per_seed", paired),
        ("min", Json::float(values[0])),
        (
            "median",
            Json::float(values[nearest_rank_index(values.len(), 50)]),
        ),
        ("max", Json::float(values[values.len() - 1])),
    ])
}

pub(super) fn summarize(profile: &str, pairs: &[Rows]) -> Result<Json, Error> {
    if pairs.is_empty()
        || MATRIX.iter().any(|&(name, role, _)| {
            matches!(role, Role::Fit | Role::Contrast(_) | Role::Validation)
                && pairs.iter().any(|p| !p.contains_key(name))
        })
    {
        return Err("incomplete paired hosting matrix".into());
    }
    let mut metrics = BTreeMap::new();
    for (name, metric) in [
        ("mean_durable_bytes", Metric::Storage),
        ("initial_transfer_bytes", Metric::Initial),
        ("background_bytes", Metric::Background),
        ("requested_read_bytes", Metric::Reads),
    ] {
        let terms = pairs
            .iter()
            .map(|rows| Terms::fit(rows, metric))
            .collect::<Result<Vec<_>, _>>()?;
        let mut sensitivity = BTreeMap::new();
        let mut validation = BTreeMap::new();
        let mut worst: f64 = 0.0;
        for &(id, role, _) in MATRIX {
            match role {
                Role::Contrast(control) => {
                    let deltas = pairs
                        .iter()
                        .map(|p| metric.value(p[id]) - metric.value(p[control]));
                    sensitivity.insert(id.into(), spread(deltas));
                }
                Role::Validation => {
                    let mut predicted = Vec::new();
                    let mut errors = Vec::new();
                    for (p, fit) in pairs.iter().zip(&terms) {
                        let actual = metric.value(p[id]);
                        if actual <= 0.0 {
                            return Err(format!("no measured {name} for {id}").into());
                        }
                        let estimate = fit.predict(metric, p[id]);
                        predicted.push(estimate);
                        let error = (estimate - actual).abs() / actual;
                        errors.push(error);
                        worst = worst.max(error);
                    }
                    validation.insert(
                        id.into(),
                        object([
                            ("predicted", spread(predicted.into_iter())),
                            ("absolute_relative_error", spread(errors.into_iter())),
                        ]),
                    );
                }
                _ => {}
            }
        }
        let interaction = pairs.iter().map(|p| {
            metric.value(p["many_at_16"])
                - metric.value(p["objects_high"])
                - (metric.value(p["peers_high"]) - metric.value(p["reference"]))
        });
        let passed = worst <= MAX_RELATIVE_ERROR;
        println!("{profile} {name}: validation max relative error {worst:.6}, within 5%: {passed}");
        metrics.insert(
            name.into(),
            object([
                ("fixed_at_one_hour", spread(terms.iter().map(|t| t.fixed))),
                (
                    "reference_overhead_bytes",
                    spread(
                        terms
                            .iter()
                            .zip(pairs)
                            .map(|(t, p)| t.overhead(p["reference"])),
                    ),
                ),
                ("per_peer", spread(terms.iter().map(|t| t.peer))),
                (
                    "per_physical_object",
                    spread(terms.iter().map(|t| t.object)),
                ),
                ("per_byte", spread(terms.iter().map(|t| t.byte))),
                (
                    "byte_basis",
                    Json::string(if matches!(metric, Metric::Reads) {
                        "requested_bytes"
                    } else {
                        "logical_bytes"
                    }),
                ),
                ("per_extra_hour", spread(terms.iter().map(|t| t.hour))),
                ("peer_object_interaction_bytes", spread(interaction)),
                ("paired_deltas_bytes", Json::Object(sensitivity)),
                ("validation", Json::Object(validation)),
                ("validation_error_limit", Json::float(MAX_RELATIVE_ERROR)),
                ("validation_passed", Json::Bool(passed)),
            ]),
        );
    }
    Ok(Json::Object(metrics))
}
