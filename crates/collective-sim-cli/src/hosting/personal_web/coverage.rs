//! Integrate half-open intervals between state changes. The joint series
//! uses the weakest collection at each instant, not the sum of outages.

use super::workload::{C, DEVICES, Disks, HOMES, by_collection, disk_names};
use super::{Error, Json, object};

pub(super) fn domains(disks: Disks) -> u32 {
    let mut homes = 0u8;
    for (i, d) in DEVICES.iter().enumerate() {
        if disks & (1 << i) != 0 {
            homes |= 1 << d.home;
        }
    }
    homes.count_ones()
}

pub(crate) struct Deficit {
    pub start_ns: u64,
    pub restored_ns: Option<u64>,
    pub min_copies: u32,
    pub min_domains: u32,
}

#[derive(Default)]
pub(crate) struct Exposure {
    pub copies: u32,
    pub domains: u32,
    pub target_met_ns: u64,
    pub outage_ns: u64,
    pub single_copy_ns: u64,
    pub single_domain_ns: u64,
    pub copy_ns: u64,
    pub domain_ns: u64,
    /// From first deficit until both constraints are met. `None` is right censoring.
    pub deficits: Vec<Deficit>,
}

impl Exposure {
    fn integrate(&mut self, start: u64, end: u64, copies: u32, homes: u32, k: u32) {
        let dt = end - start;
        self.copies = copies;
        self.domains = homes;
        self.copy_ns += u64::from(copies) * dt;
        self.domain_ns += u64::from(homes) * dt;
        self.outage_ns += u64::from(copies == 0) * dt;
        self.single_copy_ns += u64::from(copies == 1) * dt;
        self.single_domain_ns += u64::from(homes == 1) * dt;
        let open = self
            .deficits
            .last_mut()
            .filter(|gap| gap.restored_ns.is_none());
        if copies >= k && homes == HOMES.len() as u32 {
            self.target_met_ns += dt;
            if let Some(gap) = open {
                gap.restored_ns = Some(start);
            }
        } else if let Some(gap) = open {
            gap.min_copies = gap.min_copies.min(copies);
            gap.min_domains = gap.min_domains.min(homes);
        } else {
            self.deficits.push(Deficit {
                start_ns: start,
                restored_ns: None,
                min_copies: copies,
                min_domains: homes,
            });
        }
    }

    fn json(&self, cut: u64) -> Json {
        let intervals = self.deficits.iter().map(|gap| {
            object([
                ("start_ns", Json::uint(gap.start_ns)),
                ("restored_ns", Json::opt_uint(gap.restored_ns)),
                (
                    "observed_ns",
                    Json::uint(gap.restored_ns.unwrap_or(cut) - gap.start_ns),
                ),
                ("censored", Json::Bool(gap.restored_ns.is_none())),
                ("min_copies", Json::uint(gap.min_copies.into())),
                ("min_domains", Json::uint(gap.min_domains.into())),
            ])
        });
        object([
            ("copies_at_cut", Json::uint(self.copies.into())),
            ("domains_at_cut", Json::uint(self.domains.into())),
            ("target_met_ns", Json::uint(self.target_met_ns)),
            ("outage_ns", Json::uint(self.outage_ns)),
            ("single_copy_ns", Json::uint(self.single_copy_ns)),
            ("single_domain_ns", Json::uint(self.single_domain_ns)),
            ("copy_ns", Json::uint(self.copy_ns)),
            ("domain_ns", Json::uint(self.domain_ns)),
            ("deficit_intervals", Json::Array(intervals.collect())),
        ])
    }
}

#[derive(Default)]
pub(crate) struct Protection {
    pub durable: Exposure,
    pub accessible: Exposure,
}

impl Protection {
    fn json(&self, cut: u64) -> Json {
        object([
            ("durable", self.durable.json(cut)),
            ("accessible", self.accessible.json(cut)),
        ])
    }
}

pub(crate) struct Coverage {
    pub desired_copies: u32,
    pub start_ns: u64,
    pub end_ns: u64,
    pub collections: [Protection; C],
    pub aggregate: Protection,
    pub held: [Disks; C],
    pub reachable: [Disks; C],
}

impl Coverage {
    pub(super) fn new(k: u32, start_ns: u64) -> Self {
        Self {
            desired_copies: k,
            start_ns,
            end_ns: start_ns,
            collections: Default::default(),
            aggregate: Protection::default(),
            held: [0; C],
            reachable: [0; C],
        }
    }

    pub(super) fn integrate(
        &mut self,
        end: u64,
        held: [Disks; C],
        online: Disks,
    ) -> Result<(), Error> {
        let start = self.end_ns;
        if end <= start {
            return Err("empty or reversed coverage interval".into());
        }
        self.held = held;
        self.reachable = held.map(|disks| disks & online);
        for (accessible, masks) in [(false, self.held), (true, self.reachable)] {
            let mut minimum = (u32::MAX, u32::MAX);
            for (row, mask) in self.collections.iter_mut().zip(masks) {
                let (count, homes) = (mask.count_ones(), domains(mask));
                minimum = (minimum.0.min(count), minimum.1.min(homes));
                let track = if accessible {
                    &mut row.accessible
                } else {
                    &mut row.durable
                };
                track.integrate(start, end, count, homes, self.desired_copies);
            }
            let total = if accessible {
                &mut self.aggregate.accessible
            } else {
                &mut self.aggregate.durable
            };
            total.integrate(start, end, minimum.0, minimum.1, self.desired_copies);
        }
        self.end_ns = end;
        Ok(())
    }

    pub(super) fn json(&self) -> Json {
        let rows = by_collection(|c| {
            object([
                ("durable_devices_at_cut", disk_names(self.held[c])),
                ("accessible_devices_at_cut", disk_names(self.reachable[c])),
                ("durable", self.collections[c].durable.json(self.end_ns)),
                (
                    "accessible",
                    self.collections[c].accessible.json(self.end_ns),
                ),
            ])
        });
        object([
            ("desired_copies", Json::uint(self.desired_copies.into())),
            ("desired_domains", Json::uint(HOMES.len() as u64)),
            ("start_ns", Json::uint(self.start_ns)),
            ("end_ns", Json::uint(self.end_ns)),
            ("duration_ns", Json::uint(self.end_ns - self.start_ns)),
            ("collections", rows),
            ("aggregate", self.aggregate.json(self.end_ns)),
        ])
    }
}
