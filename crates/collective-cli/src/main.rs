//! Entrypoint for the same-machine `collective` preview.

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod control;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod import;
pub mod link;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod session;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod working_folder;

use std::env;
use std::ffi::OsString;
use std::io::{self, Write};
use std::process::ExitCode;

use link::{LinkError, PublicLink};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use session::{Action, Operation, Owner};

const HELP: &str = "\
collective - experimental preview (DRAFT PUBLIC)

On Linux and macOS, you can read a frozen public snapshot on this machine
or share one after you confirm. Your original files stay editable.
You can't create a living collection or edit one in place. This preview has
no versioned commits, revision history, publishing or durable backup.

Usage: collective <command> [arguments]

  help, -h, --help          Show this help
  version, -V, --version    Print the version

Sessions on Linux and macOS:
  host                      Run a foreground host until Ctrl-C or stop
  join <public-link>        Verify a snapshot; attach to host or stay at reader>
  ls <alias[/path]>         List a joined directory without opening its children
  open <public-link> <path> Read a file once without joining
  open <alias>/<path>       Read a file from a joined snapshot
  leave <alias>             Close only that reader, not a share
  serve <directory>         Review and share one frozen public snapshot
  unserve                   Withdraw the share without stopping a reader or host
  status                    Show owners, reader cache and what others can fetch
  stop                      End this account's host or standalone sessions
  stop --recover-stale      Also clear confirmed-dead local control sockets

After a crash, 'collective stop --recover-stale' stops all sessions for
this account (host, reader and share) without prompting. It leaves any
uncertain socket in place and reports UNKNOWN. Plain stop never recovers.
Linux looks in /run/user/<euid>/collective, using /tmp/collective-<euid>
only if the runtime directory is absent. macOS uses the collective folder
under the directory reported by '/usr/bin/getconf DARWIN_USER_TEMP_DIR'.

Already sharing ./town? Edit the original files. In another terminal on
the same account, run 'collective unserve', then 'collective serve ./town'.
Review and confirm the snapshot, then send the new link. Old links do not
follow changes. Serving again is not a commit and saves no past versions.

Reading donates 0 B and shares nothing. Snapshots and the temporary cache
stay in memory only. No background service starts automatically.
Direct loopback only. No private or Tor-only access.
Anyone on this machine could read your share. Only your account controls it.
Serving stays in the foreground unless an explicit host owns it.

Open writes verified file bytes to stdout and diagnostics to stderr.
Up to eight readers share a 16 MiB cache. Use the exact alias shown by join.
At reader>, type 'help' for commands or 'ls' to list the joined root.
Use 'join <link>' there to add another snapshot. Then 'ls' lists aliases.
Include the alias in paths after adding a snapshot and always in a shell.
Use 'status' or 'leave <alias>' at reader>. Ctrl-D closes all its readers.
Ctrl-C ends what that terminal owns. No uninstall is needed to stop.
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
const JOIN_USAGE: CommandError =
    CommandError::Usage("Expected 'collective join <public-link>'. No connection attempted.");
#[cfg(any(target_os = "linux", target_os = "macos"))]
const LEAVE_USAGE: CommandError = CommandError::Usage("Expected 'collective leave <alias>'.");
#[cfg(any(target_os = "linux", target_os = "macos"))]
const LS_USAGE: &str =
    "Invalid or unsafe path. Expected 'ls <alias[/path]>'. No connection attempted.";
const OPEN_USAGE: CommandError = CommandError::Usage(
    "Expected 'collective open <public-link> <path>' or 'collective open <alias>/<path>'. No connection attempted.",
);

/// Validate the whole invocation before writing anything. Neither results nor
/// diagnostics may include rejected arguments, which can contain private links.
fn parse_command(args: impl ExactSizeIterator<Item = OsString>) -> Result<Command, CommandError> {
    let mut args = args.peekable();
    let command = args.next().ok_or(CommandError::Usage("Missing command."))?;
    let action = match command.to_str() {
        Some("help" | "-h" | "--help") => Command::Print(HELP),
        Some("version" | "-V" | "--version") => {
            Command::Print(concat!("collective ", env!("CARGO_PKG_VERSION"), "\n"))
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("host") => Command::Local(Operation::Start(Owner::Host, &[])),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("serve") => {
            const USAGE: CommandError =
                CommandError::Usage("Expected 'collective serve <directory>'.");
            let path = args.next().ok_or(USAGE)?;
            let remaining = args.len();
            if session::tor_only() || path == "--tor-only" || args.any(|a| a == "--tor-only") {
                return Err(TOR_ONLY);
            }
            if path.is_empty() || path.as_encoded_bytes().starts_with(b"-") || remaining != 0 {
                return Err(USAGE);
            }
            Command::Local(Operation::Serve(path.into()))
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("unserve") => Command::Local(Operation::Unserve),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("status") => Command::Local(Operation::Status),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("stop") => Command::Local(Operation::Stop {
            recover_stale: args.next_if(|arg| arg == "--recover-stale").is_some(),
        }),
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        Some("host" | "serve" | "unserve" | "status" | "stop") => return Err(UNAVAILABLE),
        Some("--tor-only") => return Err(TOR_ONLY),
        Some(action @ ("join" | "open" | "ls" | "leave")) => {
            return parse_reader(action, args);
        }
        Some("storage" | "pin" | "donation") => {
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

fn parse_reader(
    action: &str,
    mut args: impl ExactSizeIterator<Item = OsString>,
) -> Result<Command, CommandError> {
    let usage = match action {
        "join" => JOIN_USAGE,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "ls" => CommandError::Usage(LS_USAGE),
        "open" => OPEN_USAGE,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "leave" => LEAVE_USAGE,
        _ => UNAVAILABLE,
    };
    let Some(target) = args.next() else {
        return Err(usage);
    };
    let remaining = args.len();
    let path = args.next();
    if target == "--tor-only"
        || path.as_ref().is_some_and(|arg| arg == "--tor-only")
        || args.any(|arg| arg == "--tor-only")
    {
        return Err(TOR_ONLY);
    }
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if action != "leave" && session::tor_only() {
        return Err(TOR_ONLY);
    }
    match (action, remaining) {
        ("join", 0) | ("open", 1) => {
            let input = target.to_str().ok_or(INVALID_LINK)?;
            match input.parse::<PublicLink>() {
                Err(LinkError::Invalid) => Err(INVALID_LINK),
                Err(LinkError::UnsupportedCid) => Err(CommandError::UnsupportedCid),
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                Ok(link) if action == "join" => Ok(Command::Local(Operation::Join(link))),
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                Ok(link) => {
                    let path = path
                        .and_then(|path| path.into_string().ok())
                        .filter(|path| collective_fs::draft::path_components(path).is_ok())
                        .ok_or(CommandError::Usage(
                            "Invalid relative file path. No connection attempted.",
                        ))?;
                    Ok(Command::Local(Operation::OneShot(link, path)))
                }
                #[cfg(not(any(target_os = "linux", target_os = "macos")))]
                Ok(_) => Err(UNAVAILABLE),
            }
        }
        ("join", _) => Err(usage),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        (_, 0) => {
            let invalid = match action {
                "leave" | "ls" => usage,
                _ => CommandError::Usage("Invalid reader command. No connection attempted."),
            };
            let action = target
                .to_str()
                .and_then(|target| Action::parse(action, target))
                .ok_or(invalid)?;
            Ok(Command::Local(Operation::Reader(action)))
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        (_, 0) => Err(UNAVAILABLE),
        _ => Err(usage),
    }
}

fn main() -> io::Result<ExitCode> {
    match parse_command(env::args_os().skip(1)) {
        Ok(Command::Print(text)) => write_output(text.as_bytes()),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Ok(Command::Local(command)) => finish_session(session::run(command)),
        Err(error) => command_error(error),
    }
}

fn command_error(error: CommandError) -> io::Result<ExitCode> {
    match error {
        CommandError::Usage(reason) => {
            writeln!(
                io::stderr(),
                "error: {reason}\nRun 'collective --help' for available commands."
            )?;
            Ok(ExitCode::from(2))
        }
        CommandError::UnsupportedCid => {
            writeln!(
                io::stderr(),
                "error: Unsupported CID format; update required. No connection attempted."
            )?;
            Ok(ExitCode::from(5))
        }
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn finish_session(result: Result<Option<Vec<u8>>, session::Error>) -> io::Result<ExitCode> {
    let (code, message) = match result {
        Ok(None) => return Ok(ExitCode::SUCCESS),
        Ok(Some(bytes)) => return write_output(&bytes),
        Err(error) => error.diagnostic(),
    };
    writeln!(io::stderr(), "{message}")?;
    Ok(ExitCode::from(code))
}

fn write_stdout(bytes: &[u8]) -> io::Result<()> {
    let mut out = io::stdout().lock();
    out.write_all(bytes)?;
    out.flush()
}

fn write_output(bytes: &[u8]) -> io::Result<ExitCode> {
    if let Err(error) = write_stdout(bytes) {
        writeln!(
            io::stderr(),
            "error: Cannot write output ({error}). Check the destination."
        )?;
        return Ok(ExitCode::FAILURE);
    }
    Ok(ExitCode::SUCCESS)
}
