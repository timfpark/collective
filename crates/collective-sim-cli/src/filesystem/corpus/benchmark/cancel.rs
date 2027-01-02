//! Cooperative SIGINT/SIGTERM cancellation so interrupted benchmark runs
//! unwind and drop temporary report files cleanly.

use std::sync::atomic::{AtomicBool, Ordering};

use super::Error;

static INTERRUPTED: AtomicBool = AtomicBool::new(false);

#[cfg(any(target_os = "linux", target_os = "macos"))]
static REGISTERED: std::sync::OnceLock<Result<(), String>> = std::sync::OnceLock::new();

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub(in crate::filesystem::corpus) fn install() -> Result<(), Error> {
    use signal_hook::consts::{SIGINT, SIGTERM};

    let result = REGISTERED.get_or_init(|| {
        for signal in [SIGINT, SIGTERM] {
            if let Err(err) = signal_hook::flag::register(signal, &INTERRUPTED) {
                return Err(format!("failed to register signal handler: {err}"));
            }
        }
        Ok(())
    });
    match result {
        Ok(()) => Ok(()),
        Err(msg) => Err(msg.clone().into()),
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
pub(in crate::filesystem::corpus) fn install() -> Result<(), Error> {
    Ok(())
}

pub(in crate::filesystem::corpus) fn check() -> Result<(), Error> {
    if INTERRUPTED.load(Ordering::Relaxed) {
        return Err("benchmark interrupted by signal".into());
    }
    Ok(())
}
