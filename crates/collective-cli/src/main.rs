//! Local-only entrypoint for the experimental `collective` executable.

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "Session commands are not wired yet")
)]
mod control;
pub mod link;

use std::env;
use std::io::{self, Write};
use std::process::ExitCode;

use link::{LinkError, PublicLink};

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

enum CommandError {
    Usage(&'static str),
    UnsupportedCid,
}

const UNAVAILABLE: CommandError =
    CommandError::Usage("Not available in draft preview. No connection attempted.");
const TOR_ONLY: CommandError =
    CommandError::Usage("Tor-only input unsupported. No connection attempted.");
const INVALID_LINK: CommandError = CommandError::Usage(
    "Invalid link. Private or Tor-only input unsupported. No connection attempted.",
);

/// Validate the whole invocation before writing anything. Neither results nor
/// diagnostics may include rejected arguments, which can contain private links.
fn requested_output() -> Result<&'static str, CommandError> {
    let mut args = env::args_os().skip(1);
    let command = args.next().ok_or(CommandError::Usage("Missing command."))?;
    let text = match command.to_str() {
        Some("help" | "-h" | "--help") => HELP,
        Some("version" | "-V" | "--version") => {
            concat!("collective ", env!("CARGO_PKG_VERSION"), "\n")
        }
        Some("--tor-only") => return Err(TOR_ONLY),
        Some(action @ ("join" | "open")) => {
            let target = args.next().ok_or(UNAVAILABLE)?;
            let link_form = matches!((action, args.len()), ("join", 0) | ("open", 1));
            if target == "--tor-only" || args.any(|arg| arg == "--tor-only") {
                return Err(TOR_ONLY);
            }
            if link_form {
                let input = target.to_str().ok_or(INVALID_LINK)?;
                input.parse::<PublicLink>().map_err(|error| match error {
                    LinkError::Invalid => INVALID_LINK,
                    LinkError::UnsupportedCid => CommandError::UnsupportedCid,
                })?;
            }
            return Err(UNAVAILABLE);
        }
        Some(
            "host" | "status" | "stop" | "serve" | "unserve" | "ls" | "leave" | "storage" | "pin"
            | "donation",
        ) => return Err(UNAVAILABLE),
        _ => return Err(CommandError::Usage("Unknown command or option.")),
    };
    if args.next().is_some() {
        return Err(CommandError::Usage(
            "Help and version take no additional arguments.",
        ));
    }
    Ok(text)
}

fn main() -> io::Result<ExitCode> {
    let text = match requested_output() {
        Ok(text) => text,
        Err(CommandError::Usage(reason)) => {
            writeln!(
                io::stderr(),
                "error: {reason}\nRun 'collective --help' for available commands."
            )?;
            return Ok(ExitCode::from(2));
        }
        Err(CommandError::UnsupportedCid) => {
            writeln!(
                io::stderr(),
                "error: Unsupported CID format; update required. No connection attempted."
            )?;
            return Ok(ExitCode::from(5));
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
