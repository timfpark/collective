//! HE-20/21 handoff. One disk belongs to exactly one household. A charge
//! enters the disk, home and community at the same instant; in particular a
//! household peak is not the sum of peaks reached at different times.

use collective_sim::OperationWireTelemetry as Wire;

use super::workload::{C, DEVICES, HOMES, N, by_collection};
use super::{Error, Json, object};

pub(crate) const REJECTION: &str = "HE-10: uplink queue wait missed limits and reversed ordering on direct and tor; dual was not calibrated";

#[derive(Clone, Copy)]
pub(crate) enum Phase {
    InitialSync,
    Reads,
    Edits,
    Maintenance,
    Recovery,
}

pub(crate) const PHASES: [&str; 5] = ["initial_sync", "reads", "edits", "maintenance", "recovery"];

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub(crate) struct Measured {
    pub wire: [Wire; PHASES.len()],
    pub queue_wait_ns: u128,
    pub verified_new: u64,
    pub verified_older: u64,
    pub verified_payload_bytes: u64,
    pub unreachable: u64,
}

impl Measured {
    pub fn total_wire(self) -> Wire {
        self.wire
            .into_iter()
            .fold(Wire::default(), Wire::saturating_add)
    }

    fn add(&mut self, other: Self) {
        for (wire, extra) in self.wire.iter_mut().zip(other.wire) {
            wire.tx_bytes += extra.tx_bytes;
            wire.rx_bytes += extra.rx_bytes;
        }
        self.queue_wait_ns += other.queue_wait_ns;
        self.verified_new += other.verified_new;
        self.verified_older += other.verified_older;
        self.verified_payload_bytes += other.verified_payload_bytes;
        self.unreachable += other.unreachable;
    }

    fn json(self) -> Json {
        let verified = self.verified_older + self.verified_new;
        object([
            (
                "phases",
                object(std::array::from_fn::<_, { PHASES.len() }, _>(|i| {
                    (PHASES[i], wire_json(self.wire[i]))
                })),
            ),
            ("total", wire_json(self.total_wire())),
            ("uplink_queue_wait_ns", Json::uint128(self.queue_wait_ns)),
            ("read_attempts", Json::uint(verified + self.unreachable)),
            ("verified_older", Json::uint(self.verified_older)),
            ("verified_new", Json::uint(self.verified_new)),
            ("unreachable", Json::uint(self.unreachable)),
            (
                "verified_payload_bytes",
                Json::uint(self.verified_payload_bytes),
            ),
        ])
    }
}

pub(super) fn wire_json(wire: Wire) -> Json {
    object([
        ("tx_bytes", Json::uint(wire.tx_bytes)),
        ("rx_bytes", Json::uint(wire.rx_bytes)),
    ])
}

/// No estimate variant until a validated model and bounds exist. In
/// particular, summing unknown bills must never yield a measured zero.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Service {
    Exact(Measured),
    Unsupported(&'static str),
}

impl Service {
    pub fn measured(self) -> Result<Measured, Error> {
        match self {
            Self::Exact(m) => Ok(m),
            Self::Unsupported(reason) => Err(reason.into()),
        }
    }

    fn json(self) -> Json {
        match self {
            Self::Exact(m) => object([("status", Json::string("exact")), ("value", m.json())]),
            Self::Unsupported(reason) => object([
                ("status", Json::string("unsupported")),
                ("value", Json::Null),
                ("reason", Json::string(reason)),
            ]),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Bill {
    pub used_bytes: u64,
    pub pinned_bytes: u64,
    pub peak_used_bytes: u64,
    pub durable_byte_ns: u128,
    pub service: Service,
}

impl Bill {
    fn json(&self) -> Json {
        object([
            ("used_bytes", Json::uint(self.used_bytes)),
            ("pinned_bytes", Json::uint(self.pinned_bytes)),
            ("peak_used_bytes", Json::uint(self.peak_used_bytes)),
            ("durable_byte_ns", Json::uint128(self.durable_byte_ns)),
            ("service", self.service.json()),
        ])
    }

    fn reconcile(&self, parts: impl Iterator<Item = Self>) -> Result<(), Error> {
        let mut used = 0;
        let mut pinned = 0;
        let mut time = 0;
        let mut measured = Measured::default();
        for part in parts {
            used += part.used_bytes;
            pinned += part.pinned_bytes;
            time += part.durable_byte_ns;
            match (self.service, part.service) {
                (Service::Exact(_), Service::Exact(m)) => measured.add(m),
                (Service::Unsupported(a), Service::Unsupported(b)) if a == b => {}
                _ => return Err("mixed personal web evidence".into()),
            }
        }
        if (used, pinned, time) != (self.used_bytes, self.pinned_bytes, self.durable_byte_ns)
            || matches!(self.service, Service::Exact(m) if m != measured)
        {
            return Err("personal web bills do not reconcile".into());
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Account {
    pub capacity_bytes: u64,
    pub collections: [Bill; C],
    pub aggregate: Bill,
}

impl Account {
    fn json(&self) -> Json {
        object([
            ("capacity_bytes", Json::uint(self.capacity_bytes)),
            (
                "spare_bytes",
                Json::uint(self.capacity_bytes - self.aggregate.used_bytes),
            ),
            ("aggregate", self.aggregate.json()),
            ("collections", by_collection(|i| self.collections[i].json())),
        ])
    }
}

pub(crate) struct Accounting {
    pub devices: [Account; N],
    pub households: [Account; HOMES.len()],
    pub community: Account,
    pub at_ns: u64,
}

impl Accounting {
    pub(super) fn new(capacity: [u64; N], service: Service) -> Self {
        let bill = Bill {
            used_bytes: 0,
            pinned_bytes: 0,
            peak_used_bytes: 0,
            durable_byte_ns: 0,
            service,
        };
        let empty = Account {
            capacity_bytes: 0,
            collections: [bill; C],
            aggregate: bill,
        };
        let mut result = Self {
            devices: [empty; N],
            households: [empty; HOMES.len()],
            community: empty,
            at_ns: 0,
        };
        for (disk, bytes) in capacity.into_iter().enumerate() {
            for account in result.scopes(disk) {
                account.capacity_bytes += bytes;
            }
        }
        result
    }

    fn scopes(&mut self, disk: usize) -> [&mut Account; 3] {
        [
            &mut self.devices[disk],
            &mut self.households[DEVICES[disk].home],
            &mut self.community,
        ]
    }

    pub(super) fn advance(&mut self, ns: u64) -> Result<(), Error> {
        let elapsed = ns
            .checked_sub(self.at_ns)
            .ok_or("out-of-order storage boundary")?;
        for account in self
            .devices
            .iter_mut()
            .chain(&mut self.households)
            .chain([&mut self.community])
        {
            for bill in account
                .collections
                .iter_mut()
                .chain([&mut account.aggregate])
            {
                bill.durable_byte_ns += u128::from(bill.used_bytes) * u128::from(elapsed);
            }
        }
        self.at_ns = ns;
        Ok(())
    }

    pub(super) fn hold(
        &mut self,
        disk: usize,
        c: usize,
        bytes: u64,
        pinned: bool,
    ) -> Result<(), Error> {
        let device = &self.devices[disk];
        let old = device.collections[c];
        if bytes > device.capacity_bytes - (device.aggregate.used_bytes - old.used_bytes) {
            return Err("personal web disk capacity exceeded".into());
        }
        let pinned_bytes = if pinned { bytes } else { 0 };
        for account in self.scopes(disk) {
            for bill in [&mut account.collections[c], &mut account.aggregate] {
                bill.used_bytes = bill.used_bytes - old.used_bytes + bytes;
                bill.pinned_bytes = bill.pinned_bytes - old.pinned_bytes + pinned_bytes;
                bill.peak_used_bytes = bill.peak_used_bytes.max(bill.used_bytes);
            }
        }
        Ok(())
    }

    pub(super) fn lose(&mut self, disk: usize) -> Result<(), Error> {
        for c in 0..C {
            self.hold(disk, c, 0, false)?;
        }
        let lost = self.devices[disk].capacity_bytes;
        for account in self.scopes(disk) {
            account.capacity_bytes -= lost;
        }
        Ok(())
    }

    pub(super) fn charge(&mut self, disk: usize, c: usize, delta: Measured) -> Result<(), Error> {
        for account in self.scopes(disk) {
            for bill in [&mut account.collections[c], &mut account.aggregate] {
                let Service::Exact(m) = &mut bill.service else {
                    return Err("cannot charge an unsupported projection".into());
                };
                m.add(delta);
            }
        }
        Ok(())
    }

    pub(crate) fn reconcile(&self) -> Result<(), Error> {
        if self
            .households
            .iter()
            .map(|h| h.capacity_bytes)
            .sum::<u64>()
            != self.community.capacity_bytes
        {
            return Err("personal web community capacity mismatch".into());
        }
        for account in self
            .devices
            .iter()
            .chain(&self.households)
            .chain([&self.community])
        {
            account
                .aggregate
                .reconcile(account.collections.iter().copied())?;
        }
        for (h, home) in self.households.iter().enumerate() {
            let disks = self
                .devices
                .iter()
                .enumerate()
                .filter(|(i, _)| DEVICES[*i].home == h);
            if disks.clone().map(|(_, d)| d.capacity_bytes).sum::<u64>() != home.capacity_bytes {
                return Err("personal web household capacity mismatch".into());
            }
            for c in 0..C {
                home.collections[c].reconcile(disks.clone().map(|(_, d)| d.collections[c]))?;
            }
        }
        for c in 0..C {
            let bill = self.community.collections[c];
            bill.reconcile(self.households.iter().map(|h| h.collections[c]))?;
            if let Service::Exact(m) = bill.service
                && m.wire.iter().any(|wire| wire.tx_bytes != wire.rx_bytes)
            {
                return Err("unmatched personal web interface bytes".into());
            }
        }
        Ok(())
    }

    pub(super) fn json(&self) -> Json {
        object([
            ("duration_ns", Json::uint(self.at_ns)),
            (
                "devices",
                object(std::array::from_fn::<_, N, _>(|i| {
                    (DEVICES[i].name, self.devices[i].json())
                })),
            ),
            (
                "households",
                object(std::array::from_fn::<_, { HOMES.len() }, _>(|i| {
                    (HOMES[i], self.households[i].json())
                })),
            ),
            ("community", self.community.json()),
        ])
    }
}
