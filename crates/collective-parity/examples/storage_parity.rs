//! Non-shipping protected-store acceptance. No paths, accounts or secrets as arguments.

use std::process::ExitCode;

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[path = "../tests/storage_parity/main.rs"]
pub mod checks;

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let exhaustive = match (args.next().as_deref(), args.next()) {
        (None, None) => false,
        (Some(arg), None) if arg == "--exhaustive" => true,
        (Some(arg), None) if arg == checks::WORKER => {
            return match checks::worker().await {
                Ok(()) => ExitCode::SUCCESS,
                Err(_) => ExitCode::FAILURE,
            };
        }
        _ => {
            eprintln!("usage: storage_parity [--exhaustive]");
            return ExitCode::FAILURE;
        }
    };
    match checks::run(exhaustive).await {
        Ok(report) => {
            println!("{report}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("Storage acceptance failed; stop authoring rollout: {error:?}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn main() -> ExitCode {
    eprintln!("Storage parity requires Linux or macOS");
    ExitCode::FAILURE
}
