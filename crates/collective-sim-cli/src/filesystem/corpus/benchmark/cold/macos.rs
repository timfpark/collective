use std::fs::File;
use std::os::fd::AsRawFd;

#[swift_bridge::bridge]
mod ffi {
    extern "Swift" {
        #[swift_bridge(swift_name = "fsxNoCache")]
        fn fsx_no_cache(fd: i32, value: i32) -> i32;
        #[swift_bridge(swift_name = "fsxReadAhead")]
        fn fsx_read_ahead(fd: i32, value: i32) -> i32;
        #[swift_bridge(swift_name = "fsxDiskReadBytes")]
        fn fsx_disk_read_bytes(out: *mut u64) -> i32;
    }
}

pub(super) fn no_cache(file: &File, enabled: bool) -> bool {
    ffi::fsx_no_cache(file.as_raw_fd(), i32::from(enabled)) == 0
}

pub(super) fn read_ahead(file: &File, enabled: bool) -> bool {
    ffi::fsx_read_ahead(file.as_raw_fd(), i32::from(enabled)) == 0
}

pub(super) fn read_bytes() -> Option<u64> {
    let mut bytes = 0;
    (ffi::fsx_disk_read_bytes(&mut bytes) == 0).then_some(bytes)
}
