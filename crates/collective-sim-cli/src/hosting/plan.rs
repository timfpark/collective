//! Frozen HE-09 design. Only exact rows become Stage 2 manifests. The two
//! 3 MiB overlaps are withheld from all coefficient and contrast inputs.

use crate::config::{ScenarioManifest, sha256_hex};
use crate::stage2::storage;
use crate::traffic;

use super::{Error, Json, object};

const KIB: u64 = 1024;
const MIB: u64 = 1024 * KIB;
const HOUR_MS: u64 = 3_600_000;
const WARM_MS: u64 = 4_200_000;
const INTERVAL_MS: u64 = 600_000;
pub(super) const MAX_STEPS: u64 = 1_000_000;
const READER: u64 = 3;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Change {
    None,
    Keep,
    Retire,
}

#[derive(Clone, Copy)]
pub(super) struct Case {
    leaves: u64,
    leaf_bytes: u64,
    peers: u64,
    contributors: &'static [u64],
    k: u64,
    shared_percent: u64,
    hours: u64,
    reads: u64,
    mobile: bool,
    timeout_retries: Option<u64>,
    change: Change,
}

const BASE: Case = Case {
    leaves: 32,
    leaf_bytes: 64 * KIB,
    peers: 8,
    contributors: &[0, 1, 2],
    k: 3,
    shared_percent: 0,
    hours: 1,
    reads: 4,
    mobile: false,
    timeout_retries: None,
    change: Change::None,
};
const FIVE: Case = Case {
    contributors: &[0, 1, 2, 4, 5],
    ..BASE
};
const SHARED: Case = Case {
    shared_percent: 50,
    ..BASE
};

const fn corpus(leaves: u64, leaf_kib: u64) -> Case {
    Case {
        leaves,
        leaf_bytes: leaf_kib * KIB,
        ..BASE
    }
}

#[derive(Clone, Copy)]
pub(super) enum Role {
    Fit,
    Contrast(&'static str),
    Validation,
    Infeasible(&'static str),
    Capped(&'static str),
    ModelOnly(&'static str),
}

use Role::*;

pub(super) const MATRIX: &[(&str, Role, Case)] = &[
    ("reference", Fit, BASE),
    ("bytes_low", Fit, corpus(32, 32)),
    ("bytes_high", Fit, corpus(32, 128)),
    ("objects_low", Fit, corpus(16, 128)),
    ("objects_high", Fit, corpus(64, 32)),
    ("peers_low", Fit, Case { peers: 5, ..BASE }),
    ("peers_high", Fit, Case { peers: 16, ..BASE }),
    ("six_hours", Fit, Case { hours: 6, ..BASE }),
    ("one_kib", Contrast("bytes_low"), corpus(1024, 1)),
    ("one_mib", Contrast("reference"), corpus(2, 1024)),
    (
        "many_at_16",
        Contrast("objects_high"),
        Case {
            peers: 16,
            ..corpus(64, 32)
        },
    ),
    (
        "peers_32",
        Contrast("reference"),
        Case { peers: 32, ..BASE },
    ),
    ("day", Contrast("six_hours"), Case { hours: 24, ..BASE }),
    ("idle", Contrast("reference"), Case { reads: 0, ..BASE }),
    (
        "mobile_reader",
        Contrast("reference"),
        Case {
            mobile: true,
            ..BASE
        },
    ),
    (
        "timeout",
        Contrast("reference"),
        Case {
            timeout_retries: Some(0),
            ..BASE
        },
    ),
    (
        "retry",
        Contrast("timeout"),
        Case {
            timeout_retries: Some(1),
            ..BASE
        },
    ),
    ("five_contributors", Contrast("reference"), FIVE),
    ("k2", Contrast("five_contributors"), Case { k: 2, ..FIVE }),
    ("k5", Contrast("five_contributors"), Case { k: 5, ..FIVE }),
    (
        "edited",
        Contrast("reference"),
        Case {
            change: Change::Keep,
            ..BASE
        },
    ),
    (
        "retired",
        Contrast("edited"),
        Case {
            change: Change::Retire,
            ..BASE
        },
    ),
    ("shared", Contrast("reference"), SHARED),
    (
        "shared_edited",
        Contrast("shared"),
        Case {
            change: Change::Keep,
            ..SHARED
        },
    ),
    (
        "shared_retired",
        Contrast("shared_edited"),
        Case {
            change: Change::Retire,
            ..SHARED
        },
    ),
    ("check_size", Validation, corpus(32, 96)),
    ("check_shape", Validation, corpus(48, 64)),
    (
        "shortfall",
        Infeasible("five copies on three contributing disks"),
        Case { k: 5, ..BASE },
    ),
    (
        "shared_99",
        Infeasible("99% cannot be represented by whole four-leaf subtrees in 32 positions"),
        Case {
            shared_percent: 99,
            ..BASE
        },
    ),
    (
        "mib_32",
        Capped("above the 4 MiB trial budget"),
        corpus(32, 1024),
    ),
    (
        "gib",
        Capped("above the 4 MiB trial budget"),
        corpus(1024, 1024),
    ),
    (
        "tib",
        Capped("above the Stage 2 limit of 65,536 leaves"),
        corpus(1 << 20, 1024),
    ),
    (
        "peers_100",
        Capped("above the storage observer host limit"),
        Case { peers: 100, ..BASE },
    ),
    (
        "peers_1000",
        Capped("above the storage observer host limit"),
        Case {
            peers: 1000,
            ..BASE
        },
    ),
    (
        "peers_10000",
        Capped("above the storage observer host limit"),
        Case {
            peers: 10_000,
            ..BASE
        },
    ),
    (
        "week",
        ModelOnly("outside the one-day measurement envelope"),
        Case {
            hours: 7 * 24,
            ..BASE
        },
    ),
    (
        "month",
        ModelOnly("long-run discovery and churn not calibrated"),
        Case {
            hours: 30 * 24,
            ..BASE
        },
    ),
    (
        "quarter",
        ModelOnly("long-run discovery and churn not calibrated"),
        Case {
            hours: 90 * 24,
            ..BASE
        },
    ),
];

fn slots(ids: &[u64]) -> Json {
    Json::Array(ids.iter().copied().map(Json::uint).collect())
}

impl Case {
    fn manifest(self, name: &str) -> Result<Json, Error> {
        if self.peers > storage::MAX_HOSTS as u64
            || self.leaves > 1024
            || self.leaf_bytes > MIB
            || self.leaves * self.leaf_bytes > 4 * MIB
            || self.hours > 24
            || self.k > self.contributors.len() as u64
            || self.reads > BASE.reads
        {
            return Err(format!("out-of-budget exact hosting cell: {name}").into());
        }
        let sharing = match self.shared_percent {
            0 => Json::Null,
            50 if self.leaves == 32 => {
                // Rotate the second parent's children to keep the two parents distinct.
                let rules = (0..4).map(|i| {
                    object([
                        ("source", slots(&[0, i])),
                        ("targets", Json::Array(vec![slots(&[1, (i + 1) % 4])])),
                    ])
                });
                object([("shared_subtrees", Json::Array(rules.collect()))])
            }
            _ => return Err("unsupported exact sharing rule".into()),
        };
        let cohort = |name: &str, count| {
            object([("cohort", Json::string(name)), ("count", Json::uint(count))])
        };
        // Replace one idle slot, not a disk. Try the silent peer first so
        // the pair differs by exactly one allowed retry, not by reachability.
        let timeout = self.timeout_retries.is_some();
        let honest = self.peers - u64::from(timeout);
        let silent = if timeout {
            object([
                ("count", Json::uint(1)),
                ("behavior", Json::string("silent_drop")),
            ])
        } else {
            Json::Null
        };
        let budgets = self
            .contributors
            .iter()
            .map(|slot| (slot.to_string(), Json::uint(8 * MIB)));
        let workload = if self.reads == 0 {
            Json::Null
        } else {
            let reads = (0..self.reads).map(|i| {
                object([
                    ("at_ms", Json::uint(WARM_MS + (i + 1) * 60_000)),
                    ("reader_host", Json::uint(READER)),
                    ("leaf_index", Json::uint(i % 2)),
                ])
            });
            object([("requests", Json::Array(reads.collect()))])
        };
        let edit = if self.change == Change::None {
            Json::Null
        } else {
            object([
                ("at_ms", Json::uint(WARM_MS + 900_000)),
                ("convergence_deadline_ms", Json::uint(600_000)),
                ("editor_host", Json::uint(0)),
                ("leaf_index", Json::uint(0)),
                ("mutation", Json::string("in_place")),
            ])
        };
        let retirement = if self.change == Change::Retire {
            object([
                ("at_ms", Json::uint(WARM_MS + 2_100_000)),
                ("edition", Json::uint(0)),
                ("hosts", slots(self.contributors)),
                ("mode", Json::string("collect_unreferenced")),
                ("grace_period_ms", Json::uint(300_000)),
            ])
        } else {
            Json::Null
        };
        Ok(object([
            ("schema_version", Json::uint(1)),
            ("name", Json::string(format!("hosting-{name}"))),
            ("max_steps", Json::uint(MAX_STEPS)),
            ("hostile_peers", silent),
            (
                "windows",
                object([
                    ("warmup_ms", Json::uint(WARM_MS)),
                    ("measurement_ms", Json::uint(self.hours * HOUR_MS)),
                    ("read_timeout_ms", Json::uint(45_000)),
                ]),
            ),
            (
                "dag",
                object([
                    ("depth", Json::uint(if self.leaves <= 64 { 3 } else { 5 })),
                    ("fan_out", Json::uint(4)),
                    ("leaf_count", Json::uint(self.leaves)),
                    ("leaf_bytes", Json::uint(self.leaf_bytes)),
                    ("publisher_hosts", slots(&[0])),
                    ("sharing", sharing),
                ]),
            ),
            (
                "hosts",
                object([
                    ("count", Json::uint(honest)),
                    (
                        "cohorts",
                        Json::Array(vec![
                            cohort("broadband", READER),
                            cohort(if self.mobile { "mobile" } else { "broadband" }, 1),
                            cohort("broadband", honest - READER - 1),
                        ]),
                    ),
                    ("storage_budget_bytes", Json::uint(0)),
                    ("cache_policy", Json::string("disabled")),
                    (
                        "peer_order",
                        Json::string(if timeout {
                            "configured"
                        } else {
                            "seeded_shuffle"
                        }),
                    ),
                    (
                        "hostile_peer_placement",
                        Json::string(if timeout { "first" } else { "last" }),
                    ),
                    (
                        "request_timeout_ms",
                        Json::uint(if timeout { 2000 } else { 5000 }),
                    ),
                    (
                        "max_retries_per_peer",
                        Json::uint(self.timeout_retries.unwrap_or(1)),
                    ),
                ]),
            ),
            (
                "replication",
                object([
                    ("k_target", Json::uint(self.k)),
                    ("participating_hosts", slots(self.contributors)),
                    ("host_budgets", Json::Object(budgets.collect())),
                    ("reconcile_interval_ms", Json::uint(INTERVAL_MS)),
                    ("initial_jitter_max_ms", Json::uint(20_000)),
                    ("wake_jitter_max_ms", Json::uint(500)),
                ]),
            ),
            ("workload", workload),
            ("edits", edit),
            ("edition_retirements", retirement),
        ]))
    }

    pub(super) fn prepare(
        self,
        name: &str,
        role: Role,
    ) -> Result<(Json, Option<ScenarioManifest>), Error> {
        let (status, purpose, reason) = match role {
            Fit => ("exact", "calibration", None),
            Contrast(_) => ("exact", "sensitivity", None),
            Validation => ("exact", "validation", None),
            Infeasible(why) => ("infeasible", "unsupported", Some(why)),
            Capped(why) => ("resource_capped", "unsupported", Some(why)),
            ModelOnly(why) => ("model_only", "unsupported", Some(why)),
        };
        let (manifest, hash, scenario) = if reason.is_none() {
            let manifest = self.manifest(name)?;
            let text = manifest.to_canonical_pretty()?;
            (
                manifest,
                Json::string(sha256_hex(text.as_bytes())),
                Some(ScenarioManifest::parse_str(&text)?),
            )
        } else {
            (Json::Null, Json::Null, None)
        };
        let entry = object([
            ("status", Json::string(status)),
            ("reason", reason.map_or(Json::Null, Json::string)),
            ("role", Json::string(purpose)),
            (
                "paired_with",
                if let Contrast(other) = role {
                    Json::string(other)
                } else {
                    Json::Null
                },
            ),
            ("logical_bytes", Json::uint(self.leaves * self.leaf_bytes)),
            ("leaf_bytes", Json::uint(self.leaf_bytes)),
            ("logical_leaves", Json::uint(self.leaves)),
            ("peers", Json::uint(self.peers)),
            ("contributors", slots(self.contributors)),
            ("k_target", Json::uint(self.k)),
            ("shared_percent", Json::uint(self.shared_percent)),
            ("hours", Json::uint(self.hours)),
            ("offered_reads", Json::uint(self.reads)),
            ("requested_bytes", Json::uint(self.reads * self.leaf_bytes)),
            ("edits", Json::uint(u64::from(self.change != Change::None))),
            ("retirement", Json::Bool(self.change == Change::Retire)),
            ("scenario_manifest_sha256", hash),
            ("manifest", manifest),
        ]);
        Ok((entry, scenario))
    }
}

pub(super) fn limits() -> Json {
    object([
        ("max_steps_per_pass", Json::uint(MAX_STEPS)),
        (
            "max_attempts_per_pass",
            Json::uint(traffic::MAX_ATTEMPTS as u64),
        ),
        ("max_hosts", Json::uint(storage::MAX_HOSTS as u64)),
        ("max_logical_bytes", Json::uint(4 * MIB)),
        ("max_measurement_hours", Json::uint(24)),
    ])
}
