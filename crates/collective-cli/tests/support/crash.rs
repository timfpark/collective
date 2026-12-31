//! Only explicit crash-recovery steps may account for an unflushed child.

use std::env;
use std::fs;
use std::io;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::Child;

use rustix::process::{Pid, Signal, kill_process};

pub(super) fn for_recovery(child: &mut Child) {
    let dir = env::var_os("COLLECTIVE_DX_CHILDREN");
    try_crash(child, dir.as_deref().map(Path::new)).expect("simulate a crash with SIGKILL");
}

pub(super) fn try_crash(child: &mut Child, dir: Option<&Path>) -> io::Result<()> {
    if let Some(status) = child.try_wait()? {
        return Err(io::Error::other(format!("child already exited: {status}")));
    }
    kill_process(Pid::from_child(child), Signal::KILL)?;
    let status = child.wait()?;
    if status.signal() != Some(Signal::KILL.as_raw()) {
        return Err(io::Error::other(format!("expected SIGKILL, got {status}")));
    }
    if let Some(dir) = dir {
        let name = format!("crash-{}-{}", env!("CARGO_CRATE_NAME"), child.id());
        fs::File::create_new(dir.join(name))?;
    }
    Ok(())
}
