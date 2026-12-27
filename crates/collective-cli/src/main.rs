//! Local-only entrypoint for the experimental `collective` executable.

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod control;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod import;
pub mod link;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod session;

use std::env;
use std::ffi::OsString;
use std::io::{self, Write};
use std::process::ExitCode;

use link::{LinkError, PublicLink};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use session::{Operation, Owner};

const HELP: &str = "\
collective - experimental preview (DRAFT PUBLIC)

Usage: collective <command>

  help, -h, --help          Show this help
  version, -V, --version    Print the version

Local control on Linux and macOS:
  host                      Run a foreground host until Ctrl-C or stop
  status                    Check this account's sessions
  stop                      End this account's host or standalone sessions

No automatic start. The host donates 0 B, serves nothing and contacts no peers.
Reading and sharing are not available yet. Planned preview: disposable public
data in memory, loopback only (this machine). No private or Tor-only access.
";

enum Command {
    Print(&'static str),
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    Local(Operation<'static>),
}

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
fn parse_command(
    mut args: impl ExactSizeIterator<Item = OsString>,
) -> Result<Command, CommandError> {
    let command = args.next().ok_or(CommandError::Usage("Missing command."))?;
    let action = match command.to_str() {
        Some("help" | "-h" | "--help") => Command::Print(HELP),
        Some("version" | "-V" | "--version") => {
            Command::Print(concat!("collective ", env!("CARGO_PKG_VERSION"), "\n"))
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("host") => Command::Local(Operation::Start(Owner::Host, &[])),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("status") => Command::Local(Operation::Status),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("stop") => Command::Local(Operation::Stop),
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        Some("host" | "status" | "stop") => return Err(UNAVAILABLE),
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
        Some("serve" | "unserve" | "ls" | "leave" | "storage" | "pin" | "donation") => {
            return Err(UNAVAILABLE);
        }
        _ => return Err(CommandError::Usage("Unknown command or option.")),
    };
    if args.next().is_some() {
        return Err(CommandError::Usage(
            "This command takes no additional arguments.",
        ));
    }
    Ok(action)
}

fn main() -> io::Result<ExitCode> {
    match parse_command(env::args_os().skip(1)) {
        Ok(Command::Print(text)) => write_output(text),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Ok(Command::Local(command)) => finish_session(session::run(command)),
        Err(CommandError::Usage(reason)) => {
            writeln!(
                io::stderr(),
                "error: {reason}\nRun 'collective --help' for available commands."
            )?;
            Ok(ExitCode::from(2))
        }
        Err(CommandError::UnsupportedCid) => {
            writeln!(
                io::stderr(),
                "error: Unsupported CID format; update required. No connection attempted."
            )?;
            Ok(ExitCode::from(5))
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn finish_session(result: Result<Option<String>, session::Error>) -> io::Result<ExitCode> {
    let (code, message) = match result {
        Ok(None) => return Ok(ExitCode::SUCCESS),
        Ok(Some(text)) => return write_output(&text),
        Err(session::Error::Unknown) => (1, "UNKNOWN: check the owning terminal"),
        Err(session::Error::Conflict) => (1, "Ownership conflict. Check 'collective status'."),
        Err(session::Error::Interrupted) => (130, "Interrupted."),
        Err(session::Error::Failed) => (1, "Cannot start this session."),
    };
    writeln!(io::stderr(), "{message}")?;
    Ok(ExitCode::from(code))
}

fn write_output(text: &str) -> io::Result<ExitCode> {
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
