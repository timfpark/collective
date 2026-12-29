import Darwin

func collectiveTrialDiskIoBytes(
    read_out: UnsafeMutablePointer<UInt64>,
    write_out: UnsafeMutablePointer<UInt64>
) -> Int32 {
    var info = rusage_info_v2()
    let status = withUnsafeMutablePointer(to: &info) { ptr in
        ptr.withMemoryRebound(to: rusage_info_t?.self, capacity: 1) { rebound in
            proc_pid_rusage(getpid(), RUSAGE_INFO_V2, rebound)
        }
    }
    if status != 0 {
        return status
    }
    read_out.pointee = info.ri_diskio_bytesread
    write_out.pointee = info.ri_diskio_byteswritten
    return 0
}
