import Darwin

func fsxNoCache(fd: Int32, value: Int32) -> Int32 {
    fcntl(fd, F_NOCACHE, value)
}

func fsxReadAhead(fd: Int32, value: Int32) -> Int32 {
    fcntl(fd, F_RDAHEAD, value)
}

func fsxDiskReadBytes(out: UnsafeMutablePointer<UInt64>) -> Int32 {
    var info = rusage_info_v2()
    let status = withUnsafeMutablePointer(to: &info) { ptr in
        ptr.withMemoryRebound(to: rusage_info_t?.self, capacity: 1) {
            proc_pid_rusage(getpid(), RUSAGE_INFO_V2, $0)
        }
    }
    if status == 0 {
        out.pointee = info.ri_diskio_bytesread
    }
    return status
}
