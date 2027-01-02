import Darwin

func shareTrialResidentBytes() -> UInt64 {
    var info = rusage_info_v2()
    let status = withUnsafeMutablePointer(to: &info) { ptr in
        ptr.withMemoryRebound(to: rusage_info_t?.self, capacity: 1) {
            proc_pid_rusage(getpid(), RUSAGE_INFO_V2, $0)
        }
    }
    return status == 0 ? info.ri_resident_size : 0
}

func shareTrialLiveBytes() -> UInt64 {
    var stats = malloc_statistics_t()
    // All zones, including malloc size-class rounding but not free blocks.
    malloc_zone_statistics(nil, &stats)
    return UInt64(stats.size_in_use)
}
