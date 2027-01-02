//! Driver-only HE-11 inputs. Bytes here are useful, uncompressed payload,
//! not encoded object sizes. The two homes contribute only to Sam's data.

use collective_sim::HostConfig;

use crate::config::LinkProfileConfig;
use crate::runner::calendar::population::Routine;

use super::{Error, Json, object, sha256_hex};

pub(crate) const DAYS: usize = 30;
pub(crate) const DAY: u64 = 1440;
pub(crate) const END: u64 = DAYS as u64 * DAY;
pub(crate) const MINUTE_NS: u64 = 60_000_000_000;
pub(crate) const TARGETS: [u32; 2] = [2, 3];
pub(crate) const HOMES: [&str; 2] = ["sam", "maya"];
pub(crate) const LAPTOP: usize = 0;
pub(crate) const DESKTOP: usize = 1;
pub(crate) const SERVER: usize = 2;
pub(crate) const PARTNER_A: usize = 3;
pub(crate) const PARTNER_B: usize = 4;
const MB: u64 = 1_000_000;
const GB: u64 = 1000 * MB;

#[derive(Clone, Copy)]
pub(crate) struct Device {
    pub name: &'static str,
    pub home: usize,
    pub role: &'static str,
    pub capacity_bytes: u64,
    pub routine: Routine,
    pub mixed_cohort: &'static str,
}

impl Device {
    pub fn cohort(self, profile: &str) -> &'static str {
        if profile == "dual" {
            self.mixed_cohort
        } else {
            "broadband"
        }
    }

    pub fn config(self, profile: &LinkProfileConfig, budget: u64) -> Result<HostConfig, Error> {
        let (link, mode) = profile.resolve_cohort(Some(self.cohort(&profile.name)), None)?;
        Ok(HostConfig::new(budget)
            .with_network_profile(link)
            .with_reachability(mode))
    }
}

pub(crate) const DEVICES: [Device; 5] = [
    Device {
        name: "laptop",
        home: 0,
        role: "editor",
        capacity_bytes: 32 * GB,
        routine: Routine::EveningsAndWeekends,
        mixed_cohort: "fiber",
    },
    Device {
        name: "desktop",
        home: 0,
        role: "media_import",
        capacity_bytes: 450 * GB,
        routine: Routine::Weekdays,
        mixed_cohort: "fiber",
    },
    Device {
        name: "server",
        home: 0,
        role: "home_archive",
        capacity_bytes: 1300 * GB,
        routine: Routine::Continuous,
        mixed_cohort: "fiber",
    },
    Device {
        name: "partner_a",
        home: 1,
        role: "consenting_backup",
        capacity_bytes: 1200 * GB,
        routine: Routine::Continuous,
        mixed_cohort: "tor",
    },
    Device {
        name: "partner_b",
        home: 1,
        role: "consenting_backup",
        capacity_bytes: 1500 * GB,
        routine: Routine::Continuous,
        mixed_cohort: "direct",
    },
];

#[derive(Clone, Copy)]
pub(crate) struct Collection {
    pub name: &'static str,
    pub initial_bytes: u64,
    pub pin: usize,
    pub sample_leaf_bytes: u64,
    pub small_leaf_bytes: usize,
    pub reads: [u64; 2],
    pub bytes_per_read: u64,
    pub append: bool,
}

pub(crate) const COLLECTIONS: [Collection; 5] = [
    Collection {
        name: "blog",
        initial_bytes: 100 * MB,
        pin: LAPTOP,
        sample_leaf_bytes: 4000,
        small_leaf_bytes: 2000,
        reads: [12, 6],
        bytes_per_read: 40_000,
        append: false,
    },
    Collection {
        name: "photos",
        initial_bytes: 100 * GB,
        pin: DESKTOP,
        sample_leaf_bytes: 100_000,
        small_leaf_bytes: 4000,
        reads: [4, 24],
        bytes_per_read: 4 * MB,
        append: false,
    },
    Collection {
        name: "video",
        initial_bytes: 1000 * GB,
        pin: SERVER,
        sample_leaf_bytes: 250_000,
        small_leaf_bytes: 16_000,
        reads: [1, 2],
        bytes_per_read: 500 * MB,
        append: true,
    },
    Collection {
        name: "music",
        initial_bytes: 250 * GB,
        pin: DESKTOP,
        sample_leaf_bytes: 125_000,
        small_leaf_bytes: 8000,
        reads: [6, 12],
        bytes_per_read: 10 * MB,
        append: true,
    },
    Collection {
        name: "documents",
        initial_bytes: 10 * GB,
        pin: LAPTOP,
        sample_leaf_bytes: 20_000,
        small_leaf_bytes: 1000,
        reads: [20, 4],
        bytes_per_read: 100_000,
        append: false,
    },
];

pub(crate) const N: usize = DEVICES.len();
pub(crate) const C: usize = COLLECTIONS.len();
pub(crate) type Disks = u8;

pub(super) fn by_collection(value: impl Fn(usize) -> Json) -> Json {
    object(std::array::from_fn::<_, C, _>(|i| {
        (COLLECTIONS[i].name, value(i))
    }))
}

pub(crate) const fn partner(c: usize) -> usize {
    PARTNER_A + c % 2
}

pub(crate) fn demand_minute(day: u64) -> u64 {
    day * DAY + if day % 7 < 5 { 19 * 60 } else { 12 * 60 }
}

pub(crate) fn disk_names(mask: Disks) -> Json {
    Json::Array(
        DEVICES
            .iter()
            .enumerate()
            .filter(|(i, _)| mask & (1 << i) != 0)
            .map(|(_, d)| Json::string(d.name))
            .collect(),
    )
}

pub(crate) const TRAVEL: (u64, u64) = (9 * DAY, 12 * DAY);
pub(crate) const PARTNER_AWAY: (u64, u64) = (10 * DAY, 13 * DAY);
pub(crate) const LOSS: u64 = 27 * DAY;

#[derive(Clone, Copy)]
pub(crate) struct Window {
    pub name: &'static str,
    pub partner_offline: bool,
    pub lost: Disks,
}

pub(crate) const WINDOWS: [Window; 4] = [
    Window {
        name: "normal",
        partner_offline: false,
        lost: 0,
    },
    Window {
        name: "partner_offline",
        partner_offline: true,
        lost: 0,
    },
    Window {
        name: "device_loss",
        partner_offline: false,
        lost: 1 << SERVER,
    },
    Window {
        name: "home_loss",
        partner_offline: false,
        lost: (1 << LAPTOP) | (1 << DESKTOP) | (1 << SERVER),
    },
];

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(crate) struct Activity {
    pub added_bytes: u64,
    pub deleted_bytes: u64,
    pub revised_bytes: u64,
    pub reads: u64,
    pub older_reads: u64,
    pub requested_bytes: u64,
}

impl Activity {
    fn add(&mut self, other: Self) {
        self.added_bytes += other.added_bytes;
        self.deleted_bytes += other.deleted_bytes;
        self.revised_bytes += other.revised_bytes;
        self.reads += other.reads;
        self.older_reads += other.older_reads;
        self.requested_bytes += other.requested_bytes;
    }

    fn json(self) -> Json {
        object([
            ("added_bytes", Json::uint(self.added_bytes)),
            ("deleted_bytes", Json::uint(self.deleted_bytes)),
            ("revised_bytes", Json::uint(self.revised_bytes)),
            ("read_requests", Json::uint(self.reads)),
            ("older_read_requests", Json::uint(self.older_reads)),
            ("requested_bytes", Json::uint(self.requested_bytes)),
        ])
    }
}

fn changes(day: usize) -> [(u64, u64, u64); C] {
    if day == 0 || day % 7 == 6 || day >= 27 {
        return [(0, 0, 0); C];
    }
    let saturday = u64::from(day % 7 == 5);
    [
        (0, 0, 4000),
        (saturday * 80 * MB, saturday * 8 * MB, 0),
        (u64::from(day == 12) * 20 * GB, 0, 0),
        (u64::from(day == 5) * 50 * MB, 0, 0),
        (0, 0, 8 * 20_000),
    ]
}

/// The same ordered offers feed both policies, all windows and all profiles.
/// Retain every edition until the cut. Unchanged bytes share a slot on one
/// disk; a replacement consumes new space even if the live size is unchanged.
pub(crate) struct Workload {
    pub days: [[Activity; C]; DAYS],
    pub payloads: [[Payload; C]; DAYS],
    pub inputs: Json,
    pub input_sha256: String,
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Payload {
    pub logical_bytes: u64,
    pub retained_bytes: u64,
}

impl Payload {
    fn after(initial: u64, delta: Activity) -> Self {
        Self {
            logical_bytes: initial + delta.added_bytes - delta.deleted_bytes,
            retained_bytes: initial + delta.added_bytes + delta.revised_bytes,
        }
    }
}

impl Workload {
    pub fn new() -> Result<Self, Error> {
        let mut totals = [Activity::default(); C];
        let mut payloads = [[Payload::default(); C]; DAYS];
        let days = std::array::from_fn(|day| {
            let weekend = day % 7 >= 5;
            let edits = changes(day);
            std::array::from_fn(|i| {
                let spec = COLLECTIONS[i];
                let (added_bytes, deleted_bytes, revised_bytes) = edits[i];
                let reads = spec.reads[usize::from(weekend)];
                let delta = Activity {
                    added_bytes,
                    deleted_bytes,
                    revised_bytes,
                    reads,
                    older_reads: u64::from(totals[i].added_bytes + totals[i].revised_bytes > 0),
                    requested_bytes: reads * spec.bytes_per_read,
                };
                totals[i].add(delta);
                payloads[day][i] = Payload::after(spec.initial_bytes, totals[i]);
                delta
            })
        });
        let inputs = Self::inputs(&days, totals);
        let input_sha256 = sha256_hex(inputs.to_canonical_compact()?.as_bytes());
        Ok(Self {
            days,
            payloads,
            inputs,
            input_sha256,
        })
    }

    fn inputs(days: &[[Activity; C]; DAYS], totals: [Activity; C]) -> Json {
        let mut total = Activity::default();
        let mut initial = 0;
        let mut collections = std::collections::BTreeMap::new();
        for (i, item) in COLLECTIONS.iter().enumerate() {
            total.add(totals[i]);
            initial += item.initial_bytes;
            collections.insert(
                item.name.into(),
                object([
                    ("payload", payload(item.initial_bytes, totals[i])),
                    ("local_pin", Json::string(DEVICES[item.pin].name)),
                    ("bytes_per_read", Json::uint(item.bytes_per_read)),
                    ("sample_leaf_bytes", Json::uint(item.sample_leaf_bytes)),
                    ("small_leaf_bytes", Json::uint(item.small_leaf_bytes as u64)),
                    ("small_append", Json::Bool(item.append)),
                    (
                        "days",
                        Json::Array(days.iter().map(|row| row[i].json()).collect()),
                    ),
                ]),
            );
        }
        let devices = DEVICES.map(|d| {
            (
                d.name,
                object([
                    ("household", Json::string(HOMES[d.home])),
                    ("role", Json::string(d.role)),
                    ("capacity_bytes", Json::uint(d.capacity_bytes)),
                    ("routine", Json::string(d.routine.name())),
                    ("mixed_cohort", Json::string(d.mixed_cohort)),
                ]),
            )
        });
        let span = |(a, b)| Json::Array(vec![Json::uint(a), Json::uint(b)]);
        let windows = WINDOWS.map(|w| {
            (
                w.name,
                object([
                    (
                        "partner_a_away_minutes",
                        if w.partner_offline {
                            span(PARTNER_AWAY)
                        } else {
                            Json::Null
                        },
                    ),
                    ("lost_devices", disk_names(w.lost)),
                    ("loss_minute", Json::opt_uint((w.lost != 0).then_some(LOSS))),
                ]),
            )
        });
        object([
            ("fixture", Json::string("sam-personal-web-v1")),
            (
                "generator",
                Json::string("synthetic-dag-leaf-v1/he10-archive-v1"),
            ),
            (
                "retention",
                Json::string("all_editions_unique_payload_per_disk"),
            ),
            ("decimal_bytes_per_gb", Json::uint(GB)),
            ("days", Json::uint(DAYS as u64)),
            (
                "demand_minutes",
                Json::Array(
                    (0..DAYS as u64)
                        .map(|day| Json::uint(demand_minute(day)))
                        .collect(),
                ),
            ),
            (
                "device_order",
                Json::Array(DEVICES.map(|d| Json::string(d.name)).into()),
            ),
            (
                "collection_order",
                Json::Array(COLLECTIONS.map(|c| Json::string(c.name)).into()),
            ),
            (
                "placement",
                Json::string("whole_collection_peak_pin_first_ascending_device_mask"),
            ),
            (
                "inventory",
                Json::string("initial_preplaced_update_when_awake_no_repair"),
            ),
            (
                "small_and_sample_source",
                by_collection(|c| Json::string(DEVICES[partner(c)].name)),
            ),
            ("desired_domains", Json::uint(HOMES.len() as u64)),
            (
                "copy_targets",
                Json::Array(TARGETS.map(|k| Json::uint(k.into())).into()),
            ),
            ("devices", object(devices)),
            ("laptop_travel_minutes", span(TRAVEL)),
            ("windows", object(windows)),
            ("collections", Json::Object(collections)),
            ("aggregate", payload(initial, total)),
        ])
    }
}

fn payload(initial: u64, delta: Activity) -> Json {
    let sizes = Payload::after(initial, delta);
    object([
        ("initial_logical_bytes", Json::uint(initial)),
        ("logical_bytes", Json::uint(sizes.logical_bytes)),
        ("retained_bytes", Json::uint(sizes.retained_bytes)),
        ("activity", delta.json()),
    ])
}
