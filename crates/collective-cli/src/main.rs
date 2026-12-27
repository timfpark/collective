//! Local-only entrypoint for the experimental `collective` executable.

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "Session commands are not wired yet")
)]
mod control;

use std::env;
use std::io::{self, Write};
use std::process::ExitCode;

const HELP: &str = "\
collective - experimental preview (DRAFT PUBLIC)

Usage: collective <command>

  help, -h, --help          Show this help
  version, -V, --version    Print the version

Only help and version are available. They need no account, create no state,
start no service, open no listener and make no network connections.

Planned preview: public data only, disposable in-memory sessions, loopback only
(this machine). No private or Tor-only access and no durable storage.
";

/// Validate the whole invocation before writing anything. Neither results nor
/// diagnostics may include rejected arguments, which can contain private links.
fn requested_output() -> Result<&'static str, &'static str> {
    let mut args = env::args_os().skip(1);
    let command = args.next().ok_or("Missing command.")?;
    let text = match command.to_str() {
        Some("help" | "-h" | "--help") => HELP,
        Some("version" | "-V" | "--version") => {
            concat!("collective ", env!("CARGO_PKG_VERSION"), "\n")
        }
        Some(
            "host" | "status" | "stop" | "serve" | "unserve" | "join" | "ls" | "open" | "leave"
            | "storage" | "pin" | "donation",
        ) => return Err("Not available in draft preview. No connection attempted."),
        _ => return Err("Unknown command or option."),
    };
    if args.next().is_some() {
        return Err("Help and version take no additional arguments.");
    }
    Ok(text)
}

fn main() -> io::Result<ExitCode> {
    let text = match requested_output() {
        Ok(text) => text,
        Err(reason) => {
            writeln!(
                io::stderr(),
                "error: {reason}\nRun 'collective --help' for available commands."
            )?;
            return Ok(ExitCode::from(2));
        }
    };

    let mut out = io::stdout().lock();
    if let Err(error) = out.write_all(text.as_bytes()).and_then(|()| out.flush()) {
        writeln!(
            io::stderr(),
            "error: Cannot write output ({error}). Check the destination."
        )?;
        return Ok(ExitCode::FAILURE);
    }
    Ok(ExitCode::SUCCESS)
}
