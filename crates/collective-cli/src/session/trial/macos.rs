#[swift_bridge::bridge]
mod ffi {
    extern "Swift" {
        #[swift_bridge(swift_name = "shareTrialResidentBytes")]
        fn resident_bytes() -> u64;
        #[swift_bridge(swift_name = "shareTrialLiveBytes")]
        fn live_bytes() -> u64;
    }
}

pub(super) fn memory() -> (Option<u64>, Option<u64>) {
    let nonzero = |bytes| (bytes != 0).then_some(bytes);
    (nonzero(ffi::resident_bytes()), nonzero(ffi::live_bytes()))
}
