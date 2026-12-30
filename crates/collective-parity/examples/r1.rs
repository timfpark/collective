//! ADR 0020 R1a. Dev-only, one computer, no LAN adapter or authorization.

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[path = "../tests/r1/main.rs"]
pub mod lab;

use std::process::ExitCode;

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    match lab::run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("R1 loopback stopped: {error:?}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn main() -> ExitCode {
    eprintln!("R1 rehearsal requires macOS or Linux");
    ExitCode::FAILURE
}
