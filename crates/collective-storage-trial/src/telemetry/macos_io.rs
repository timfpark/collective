//! Synchronous in-process bridge for macOS per-process storage I/O byte
//! counters (`proc_pid_rusage` / `RUSAGE_INFO_V2`).

use super::{Failure, Result};

#[swift_bridge::bridge]
mod ffi {
    extern "Swift" {
        #[swift_bridge(swift_name = "collectiveTrialDiskIoBytes")]
        fn collective_trial_disk_io_bytes(read_out: *mut u64, write_out: *mut u64) -> i32;
    }
}

pub(super) fn disk_io_bytes() -> Result<(u64, u64)> {
    let mut read_bytes = 0u64;
    let mut write_bytes = 0u64;
    let status = ffi::collective_trial_disk_io_bytes(&mut read_bytes, &mut write_bytes);
    if status != 0 {
        return Err(Failure::CountersUnavailable);
    }
    Ok((read_bytes, write_bytes))
}
