//! Test the preflight boundary, not a post-write high-water alarm. Measure
//! the third flush on a separate copy and reserve its peak growth plus one
//! full scratch image for recovery. This is a fixed trial, not a prediction
//! of arbitrary database growth or a guarantee against a later full device.

use collective_storage::{CapacityBudget, LocalStoreError};

use super::{Disk, Exercise, Image, Probe, Results, Rig, TrialEngine};
use crate::engine::{CATALOG_CHARGE, PIN_CHARGE};
use crate::telemetry::{Failure, Result};

#[derive(Clone, Copy)]
struct Request {
    logical: u64,
    growth: u64,
    scratch: u64,
}

#[derive(Clone, Copy)]
struct Limits {
    logical: u64,
    disk: u64,
    available: u64,
}

fn add(limit: u64, used: u64, extra: u64) -> Result<u64> {
    CapacityBudget::new(limit)
        .check_addition(used, extra)
        .map_err(|error| match error {
            LocalStoreError::CapacityExceeded { .. } => Failure::CapacityExceeded,
            _ => Failure::IncorrectCharge,
        })
}

fn allocated(disk: &Disk) -> Result<u64> {
    disk.session()?.dir.blocks()?.allocated_bytes()
}

fn save(rig: &Rig<'_>, disk: &mut Disk, request: Request, limits: Limits) -> Result<()> {
    for records in [&disk.live, &disk.durable] {
        let used = add(limits.logical, records.object_bytes, records.metadata_bytes)?;
        add(limits.logical, used, request.logical)?;
    }
    let peak = add(limits.disk, allocated(disk)?, request.growth)?;
    add(limits.disk, peak, request.scratch)?;
    let fs = rustix::fs::fstatvfs(&disk.session()?.dir.db).map_err(|_| Failure::Io)?;
    let free = fs
        .f_bavail
        .checked_mul(fs.f_frsize)
        .ok_or(Failure::CapacityExceeded)?;
    add(free.min(limits.available), request.growth, request.scratch)?;
    rig.trace.apply(disk, 3)
}

pub(super) fn exercise(rig: &Rig<'_>, results: &mut Results<'_>, base: &Image) -> Result<()> {
    let request = base.isolated(|path| {
        let mut disk = rig.recover(path, 2..=2, &Probe::default())?;
        disk.begin_phase()?;
        let initial = allocated(&disk)?;
        let logical = rig
            .trace
            .input
            .save(3)
            .puts
            .iter()
            .try_fold(CATALOG_CHARGE + PIN_CHARGE, |n, key| {
                add(u64::MAX, n, rig.trace.input.nodes[key].bytes.len() as u64)
            })?;
        rig.trace.apply(&mut disk, 3)?;
        disk.checkpoint()?;
        let peak = disk.counters()?.peak_disk_blocks.allocated_bytes()?;
        Ok(Request {
            logical,
            growth: peak.checked_sub(initial).ok_or(Failure::IncorrectCharge)?,
            scratch: peak,
        })
    })?;
    base.isolated(|path| {
        let mut disk = rig.recover(path, 2..=2, &Probe::default())?;
        let used = add(u64::MAX, disk.live.object_bytes, disk.live.metadata_bytes)?;
        let needed = add(u64::MAX, request.growth, request.scratch)?;
        let fit = Limits {
            logical: add(u64::MAX, used, request.logical)?,
            disk: add(u64::MAX, allocated(&disk)?, needed)?,
            available: needed,
        };
        let unlimited = Limits {
            logical: u64::MAX,
            disk: u64::MAX,
            available: u64::MAX,
        };
        for (ask, limits) in [
            (
                request,
                Limits {
                    logical: fit.logical - 1,
                    ..fit
                },
            ),
            (
                request,
                Limits {
                    disk: fit.disk - 1,
                    ..fit
                },
            ),
            (
                request,
                Limits {
                    available: fit.available - 1,
                    ..fit
                },
            ),
            (
                Request {
                    logical: u64::MAX,
                    ..request
                },
                unlimited,
            ),
            (
                Request {
                    growth: u64::MAX,
                    ..request
                },
                unlimited,
            ),
            (
                Request {
                    scratch: u64::MAX,
                    ..request
                },
                unlimited,
            ),
        ] {
            let before = Image::capture(path)?;
            let rejected = save(rig, &mut disk, ask, limits);
            if rejected != Err(Failure::CapacityExceeded)
                || !disk.staged.is_empty()
                || !disk.order.is_empty()
                || disk.revision != 2
                || disk.live != disk.durable
                || Image::capture(path)? != before
            {
                return Err(Failure::Reservation);
            }
            rig.trace.compare(&mut disk, 2)?;
            results.case(Exercise::Reservations, Ok(()));
        }
        disk.begin_phase()?;
        save(rig, &mut disk, request, fit)?;
        disk.checkpoint()?;
        let peak = disk.counters()?.peak_disk_blocks.allocated_bytes()?;
        if add(u64::MAX, disk.live.object_bytes, disk.live.metadata_bytes)? != fit.logical
            || add(u64::MAX, peak, request.scratch)? > fit.disk
        {
            return Err(Failure::Reservation);
        }
        disk.reopen()?;
        results.case(Exercise::Reservations, rig.trace.compare(&mut disk, 3));
        Ok(())
    })
}
