use super::accounting::{Accounting, Measured, Phase, Service};
use super::month::{Placement, placement};
use super::*;

fn direct() -> Result<LinkProfileConfig, Error> {
    Ok(LoadedLinkProfile::from_path(Path::new("../../scenarios/profiles/direct.json"))?.config)
}

#[test]
fn joint_capacity_honors_local_pins_and_never_substitutes_a_lower_target() -> Result<(), Error> {
    let peak = Workload::new()?.payloads[DAYS - 1].map(|p| p.retained_bytes);
    let mut capacity = DEVICES.map(|d| d.capacity_bytes);
    for k in TARGETS {
        let Placement::Feasible(slots) = placement(peak, capacity, k, 0)? else {
            panic!("fixture must fit before loss");
        };
        for (c, mask) in slots.iter().enumerate() {
            assert_eq!(mask.count_ones(), k);
            assert_eq!(coverage::domains(*mask), 2);
            assert_ne!(mask & (1 << COLLECTIONS[c].pin), 0);
        }
        for (i, cap) in capacity.iter().enumerate() {
            let used: u64 = (0..C)
                .filter(|&c| slots[c] & (1 << i) != 0)
                .map(|c| peak[c])
                .sum();
            assert!(used <= *cap);
        }
    }
    capacity[PARTNER_A] = 0;
    assert!(matches!(
        placement(peak, capacity, 2, 0)?,
        Placement::Feasible(_)
    ));
    assert!(matches!(
        placement(peak, capacity, 3, 0)?,
        Placement::Infeasible {
            reason: "insufficient_device_capacity",
            ..
        }
    ));
    // Every collection alone still fits the partner disk, but not their union.
    capacity[PARTNER_B] = *peak.iter().max().unwrap();
    assert!(matches!(
        placement(peak, capacity, 2, 0)?,
        Placement::Infeasible {
            reason: "insufficient_joint_capacity",
            ..
        }
    ));
    capacity[LAPTOP] = 0;
    assert!(matches!(
        placement(peak, capacity, 2, 0)?,
        Placement::Infeasible {
            reason: "pin_capacity",
            ..
        }
    ));
    assert!(placement(peak, capacity, 1, 0).is_err());
    Ok(())
}

#[test]
fn days_keep_old_bytes_and_offline_disks_without_promising_service() -> Result<(), Error> {
    let work = Workload::new()?;
    let photos = work.payloads[5][1];
    assert_eq!(photos.retained_bytes - photos.logical_bytes, 8_000_000);
    assert_eq!(photos.retained_bytes, work.payloads[6][1].retained_bytes);
    let profile = direct()?;
    let [normal, away, device, home] = WINDOWS;
    let base = work.month(1000, &profile, 2, normal)?.inventory.unwrap();
    let offline = work.month(1000, &profile, 2, away)?.inventory.unwrap();
    assert_eq!(base.offered, offline.offered);
    assert!(base.no_route.iter().all(|&n| n == 0));
    assert!(offline.no_route[0] > 0);
    assert_eq!(base.accounting.at_ns, 30 * 86_400_000_000_000);
    let total = base.accounting.community.aggregate;
    assert_eq!(total.pinned_bytes, 1_380_473_772_000);
    assert_eq!(total.used_bytes, 2 * total.pinned_bytes);
    assert_eq!(
        total.used_bytes,
        offline.accounting.community.aggregate.used_bytes
    );
    assert_eq!(total.service, Service::Unsupported(REJECTION));
    assert!(total.service.measured().is_err());
    let day = DAY * MINUTE_NS;
    // Video stays on the sleeping backup; only the day-12 import is missing.
    let video = &offline.coverage.collections[2];
    assert_eq!(video.durable.single_copy_ns, day);
    assert_eq!(video.accessible.single_copy_ns, 3 * day);
    assert_eq!(video.accessible.deficits[0].restored_ns, Some(13 * day));
    let storage = &offline.accounting.devices[PARTNER_A].collections[2];
    assert_eq!(
        storage.durable_byte_ns,
        u128::from(day) * (13 * 1_000_000_000_000 + 17 * 1_020_000_000_000)
    );

    let loss = work.month(1000, &profile, 3, device)?;
    assert!(matches!(
        loss.remaining,
        Some(Placement::Infeasible {
            reason: "insufficient_device_capacity",
            collection: Some(2)
        })
    ));
    let after = loss.inventory.unwrap();
    let video = &after.coverage.collections[2].durable;
    assert_eq!((video.copies, video.domains), (2, 1));
    assert_eq!(video.deficits[0].start_ns, 27 * day);
    assert_eq!(video.deficits[0].restored_ns, None);
    assert_eq!(after.accounting.devices[SERVER].capacity_bytes, 0);
    assert!(after.accounting.devices[SERVER].aggregate.peak_used_bytes > 0);
    let loss = work.month(1000, &profile, 3, home)?;
    assert!(matches!(
        loss.remaining,
        Some(Placement::Infeasible {
            reason: "missing_home",
            ..
        })
    ));
    let after = loss.inventory.unwrap();
    assert_eq!(after.accounting.households[0].capacity_bytes, 0);
    assert!(
        after
            .coverage
            .collections
            .iter()
            .all(|p| p.durable.domains == 1)
    );
    Ok(())
}

#[test]
fn bounded_loss_preserves_old_and_new_reads_and_bills_the_replacement() -> Result<(), Error> {
    let trial = bounded::run(1000, &direct()?, 3)?;
    let mut bills = trial.accounting;
    let observed = bills.community.aggregate.service.measured()?;
    assert_eq!(
        (
            observed.verified_older,
            observed.verified_new,
            observed.unreachable
        ),
        (7, 7, 2)
    );
    assert!(
        observed
            .wire
            .iter()
            .all(|w| w.tx_bytes > 0 && w.tx_bytes == w.rx_bytes)
    );
    let repair = Phase::Recovery as usize;
    assert_eq!(
        observed.wire[repair].tx_bytes,
        bills
            .households
            .iter()
            .map(|h| h.aggregate.service.measured().unwrap().wire[repair].tx_bytes)
            .sum()
    );
    let gap = &trial.coverage.aggregate.durable.deficits[0];
    assert_eq!(gap.start_ns, trial.loss_ns);
    assert!(gap.restored_ns.unwrap() > trial.loss_ns);
    assert_eq!(trial.coverage.aggregate.durable.domains, 2);
    assert_eq!(trial.coverage.aggregate.durable.copies, 3);
    assert_eq!(bills.devices[LAPTOP].aggregate.used_bytes, 0);
    assert!(bills.devices[LAPTOP].aggregate.durable_byte_ns > 0);
    assert!(
        bills.community.aggregate.peak_used_bytes
            < bills
                .devices
                .iter()
                .map(|d| d.aggregate.peak_used_bytes)
                .sum()
    );
    bills.households[1].collections[0].durable_byte_ns += 1;
    assert!(bills.reconcile().is_err());
    Ok(())
}

#[test]
fn reject_invalid_samples_and_unmeasured_charges() -> Result<(), Error> {
    for (size, leaf) in [
        (100, 0),
        (100, 3),
        (3, 1),
        (1_000_000_000_001, 1),
        (1 << 24, 1 << 21),
    ] {
        let config = collective_sim::HostConfig::new(0);
        assert!(reads::sample_archive(size, leaf, config.clone(), config, 1000).is_err());
    }
    let mut ledger = Accounting::new([8; N], Service::Unsupported(REJECTION));
    assert!(ledger.charge(0, 0, Measured::default()).is_err());
    ledger.hold(0, 0, 8, true)?;
    assert!(ledger.hold(0, 1, 1, false).is_err());
    ledger.reconcile()?;
    Ok(())
}
