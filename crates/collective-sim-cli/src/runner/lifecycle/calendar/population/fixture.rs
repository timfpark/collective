//! Synthetic Monday-based population v1. Each row is one physical disk;
//! contacts share its handler, lifecycle, access link and storage budget.

use collective_runtime::ChaCha20RngSource;
use collective_sim::{HostConfig, HostId, NetworkProfile};
use collective_transport::ReachabilityMode;

use crate::config::LinkProfileConfig;

use super::super::schedule::{Action, Calendar, DAY, Device, END, HOUR, READER, WEEK, Weekly};
use super::Error;

pub(super) const LEARN_END: u64 = 4 * WEEK;
pub(super) const TARGET: usize = 3;
const CUT: (u64, u64) = (49 * DAY + 18 * HOUR, 51 * DAY + 18 * HOUR);
const LOSS: u64 = 50 * DAY + 12 * HOUR;
const HOME_POWER: &str = "home_power";
const OFFICE_OPERATOR: &str = "office_operator";

#[derive(Clone, Copy)]
pub(crate) enum Routine {
    Continuous,
    Weekdays,
    EveningsAndWeekends,
    Bursts,
    Irregular,
    Daytime,
}

impl Routine {
    pub fn name(self) -> &'static str {
        match self {
            Self::Continuous => "continuous",
            Self::Weekdays => "weekdays",
            Self::EveningsAndWeekends => "evenings_and_weekends",
            Self::Bursts => "bursts",
            Self::Irregular => "irregular",
            Self::Daytime => "daytime",
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Member {
    pub name: &'static str,
    pub domain: &'static str,
    pub routine: Routine,
    pub link: &'static str,
    pub inbound: Option<ReachabilityMode>,
    pub budget: u64,
    pub uplink_bps: Option<u64>,
    pub contacts: u64,
    pub arrival: u64,
    pub sample_every: u64,
}

impl Member {
    const fn new(name: &'static str, domain: &'static str, link: &'static str, kib: u64) -> Self {
        Self {
            name,
            domain,
            routine: Routine::Continuous,
            link,
            inbound: None,
            budget: kib * 1024,
            uplink_bps: None,
            contacts: 1,
            arrival: 0,
            sample_every: 1,
        }
    }
}

impl Routine {
    /// Expand the same population hours for a shorter, driver-only inventory
    /// window. The disk starts awake; absence overrides even continuous hours.
    pub(crate) fn power_changes(
        self,
        name: &str,
        rng: &ChaCha20RngSource,
        end: u64,
        away: Option<(u64, u64)>,
    ) -> Vec<(u64, bool)> {
        let mut device = Device::default();
        self.sessions(name, &mut device, rng, false);
        device.away.extend(away);
        let mut changes = Vec::new();
        device.power(READER, end, &mut changes);
        changes
            .into_iter()
            .map(|(minute, action)| (minute, action == Action::Wake(READER)))
            .collect()
    }

    fn sessions(self, name: &str, device: &mut Device, rng: &ChaCha20RngSource, shift: bool) {
        let mut clock = rng.derive_chacha(name);
        let daily = &[0, 1, 2, 3, 4, 5, 6];
        let hours = |weekdays, start, length| Weekly {
            weekdays,
            start: start * HOUR,
            length: length * HOUR,
            phase: 0,
            jitter: 0,
        };
        match self {
            Routine::Continuous => device.awake.push((0, END)),
            Routine::Weekdays => {
                let work = |start| hours(&[0, 1, 2, 3, 4], start, 9);
                device.repeat(0..LEARN_END, work(8), &mut clock);
                device.repeat(LEARN_END..END, work(if shift { 17 } else { 8 }), &mut clock);
            }
            Routine::EveningsAndWeekends => {
                device.repeat(0..END, hours(daily, 18, 5), &mut clock);
                device.repeat(0..END, hours(&[5, 6], 10, 8), &mut clock);
            }
            Routine::Bursts => {
                for hour in [6, 12, 18] {
                    let burst = Weekly {
                        weekdays: daily,
                        start: hour * HOUR,
                        length: 45,
                        phase: 0,
                        jitter: 90,
                    };
                    device.repeat(0..END, burst, &mut clock);
                }
            }
            Routine::Irregular => device.add_irregular_sessions(rng),
            Routine::Daytime => device.repeat(0..END, hours(daily, 6, 16), &mut clock),
        }
    }
}

impl Member {
    pub fn config(self, profile: &LinkProfileConfig) -> Result<HostConfig, Error> {
        let (mut network, mode) = profile.resolve_cohort(Some(self.link), self.inbound)?;
        if let Some(bps) = self.uplink_bps {
            let (NetworkProfile::Direct(link)
            | NetworkProfile::Tor {
                access_link: link, ..
            }
            | NetworkProfile::Dual {
                access_link: link, ..
            }) = &mut network;
            link.uplink_bps = bps;
        }
        Ok(HostConfig::new(self.budget)
            .with_network_profile(network)
            .with_reachability(mode))
    }
}

const OFFICE: Member = Member {
    routine: Routine::Weekdays,
    ..Member::new("weekday_desktop", OFFICE_OPERATOR, "broadband", 64)
};

pub(super) const MEMBERS: [Member; 8] = [
    Member {
        contacts: 2,
        ..Member::new("home_server", HOME_POWER, "broadband", 256)
    },
    OFFICE,
    Member {
        name: "matched_desktop",
        ..OFFICE
    },
    Member {
        routine: Routine::EveningsAndWeekends,
        ..Member::new("laptop", HOME_POWER, "nat_broadband", 32)
    },
    Member {
        routine: Routine::Bursts,
        sample_every: 3,
        ..Member::new("phone", "mobile", "mobile", 8)
    },
    Member::new("institutional_server", "campus", "fiber", 1024),
    Member {
        routine: Routine::Irregular,
        arrival: 5 * WEEK,
        ..Member::new("irregular_volunteer", "volunteer", "broadband", 32)
    },
    Member {
        routine: Routine::Daytime,
        uplink_bps: Some(512_000),
        ..Member::new("rural_host", "rural", "broadband", 4)
    },
];

pub(super) fn disk(slot: usize) -> HostId {
    HostId(slot as u64 + 1)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Case {
    Normal,
    NoOutage,
    Holiday,
    ChangedRoutine,
    HouseholdOutage,
    IspOutage,
    AsymmetricPartition,
    SilentLoss,
    ExplicitWithdrawal,
    SecondFailure,
}

pub(super) const CASES: [(&str, Case); 10] = [
    ("normal", Case::Normal),
    ("no_outage", Case::NoOutage),
    ("holiday", Case::Holiday),
    ("changed_routine", Case::ChangedRoutine),
    ("household_outage", Case::HouseholdOutage),
    ("isp_outage", Case::IspOutage),
    ("asymmetric_partition", Case::AsymmetricPartition),
    ("silent_loss", Case::SilentLoss),
    ("explicit_withdrawal", Case::ExplicitWithdrawal),
    ("second_failure", Case::SecondFailure),
];

pub(super) fn events(case: Case, source: &ChaCha20RngSource) -> Vec<(u64, Action)> {
    let rng = source.derive_scope("population-v1");
    let ids: [HostId; MEMBERS.len()] = std::array::from_fn(disk);
    let [home, _, twin, _, _, campus, _, rural] = ids;
    let mut calendar = Calendar::new(ids);
    let mut extra = Vec::new();
    for (i, member) in MEMBERS.iter().enumerate() {
        let id = ids[i];
        let device = &mut calendar.devices[i];
        member.routine.sessions(
            member.name,
            device,
            &rng,
            id == twin && case == Case::ChangedRoutine,
        );
        if member.arrival > 0 {
            device.away.push((0, member.arrival));
        }
        extra.push((member.arrival, Action::Offer(id)));
        if id == rural && case != Case::NoOutage {
            for wed in (2 * DAY..END).step_by(WEEK as usize) {
                device.outages.push((wed + 11 * HOUR, wed + 13 * HOUR));
            }
        }
        match case {
            Case::Holiday if member.domain == OFFICE_OPERATOR => {
                device.away.push((5 * WEEK, 6 * WEEK));
            }
            Case::HouseholdOutage | Case::SecondFailure if member.domain == HOME_POWER => {
                device.away.push(CUT);
            }
            Case::IspOutage if member.domain == HOME_POWER || id == rural => {
                device.outages.push(CUT);
            }
            Case::AsymmetricPartition if id == home => extra.extend([
                (CUT.0, Action::CutOneWay(id, READER)),
                (CUT.1, Action::HealOneWay(id, READER)),
            ]),
            Case::SilentLoss | Case::SecondFailure if id == campus => device.lost_at = Some(LOSS),
            Case::ExplicitWithdrawal if id == campus => extra.push((LOSS, Action::Withdraw(id))),
            _ => {}
        }
    }
    let mut events = calendar.expand();
    events.extend(extra);
    events.sort_unstable();
    events
}
