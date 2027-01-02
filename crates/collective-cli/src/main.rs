//! Entrypoint for the same-machine preview and separate account storage.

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
use std::ffi::{OsStr, OsString};
use std::io::{self, Write};
use std::process::ExitCode;

use link::{LinkError, PublicLink};
#[cfg(any(target_os = "linux", target_os = "macos"))]
use session::{Action, Join, Operation, Owner};

const HELP: &str = "\
collective - DRAFT PUBLIC | Direct (loopback only; not anonymous)
Usage: collective <command> [--verbose] [arguments]

Read or share a frozen public snapshot on Linux or macOS:
  join <public-link>        Browse a snapshot. At [/] reader>, type 'help'.
  join --as <alias> <public-link>  Choose a local reader name
  rename <old> <new>        Change only a joined reader's local name
  ls                        List joined names without contacting peers
  ls <alias[/path]>         List a joined directory, e.g. collective ls town
  open <alias>/<path>       Read a file, e.g. collective open town/page-07.txt
  open <public-link> <path> Read once without joining
  share [--as <name>] <directory>  Review a snapshot for anyone on this machine
  shares                    List active shares, not joined readers
  link [--share] <name>     Print an active share's existing link
  host                      Keep readers and shares in this foreground host

Protected local storage on Linux or macOS:
  create [--exclude <relative-path>]...  Register this folder, without saving files
  storage init              Review protected local storage in a terminal
  storage status            Verify local storage without setting it up
  storage rotate            Change the local storage key or finish pending cleanup
  storage retire            Permanently remove this account store and its keys
  storage backup <archive> --key-fd <fd>   Export an encrypted account snapshot
  storage restore <archive> --key-fd <fd> --store-dir <new-directory>
  storage reconcile         Check a restored store before enabling writes

Manage sessions or get help:
  status                    See what's running and who owns it
  leave <alias>             Close one reader, not a share
  unshare [name]            Withdraw one share; name it when there are several
  stop                      End all sessions for this account
  stop --recover-stale      Stop all without prompting; clear proven stale sockets
  help, -h, --help          Show this help
  version, -V, --version    Print the version

Aliases: serve for share, unserve for unshare. Same options and limits.
Up to eight readers and four shares. Ctrl-C ends what this terminal owns.
Without a host, keep join and the first share open. Only your account controls them.
Reading shares nothing and donates 0 B. Edit originals, not snapshots.
Preview snapshots stay in memory. No commits, publishing, durable backup of previews,
private access or Tor.
No background service starts automatically.
Add --verbose for details on stderr, e.g. collective status --verbose
";

const HELP_DETAILS: &str = "\
Use the whole quoted link: collective join '<public-link>'
Without a host, the first share terminal owns all shares, separate from join.
Closing an attached tab does NOT end a confirmed share or reader.
Up to eight readers share a 16 MiB temporary cache. Use the exact name
shown by 'collective ls'. A link's name is a suggestion, not proof of identity.
Open writes only verified file bytes to stdout.

Share captures the actual folder, including hidden files, not a saved edition.
Working-folder exclusions and ignore rules do not apply. Press Enter to decline.
Use 'collective share --as town ./town' to choose the public link name.
If also reading town, use 'collective link --share town' for the share.
Already sharing town? Edit the original files. In another terminal on
the same account, run 'collective unshare town', then 'collective share ./town'.
Review and confirm, then send the new link. Old links do not follow changes.
Withdrawing a share cannot recall downloaded copies.
Sharing again is not a commit and saves no past versions or durable backup.

After a crash, 'collective stop --recover-stale' leaves uncertain sockets
in place and reports UNKNOWN. Plain stop never recovers stale sockets.
Linux looks in /run/user/<euid>/collective, using /tmp/collective-<euid>
only if the runtime directory is absent. macOS uses the collective folder
under the directory reported by '/usr/bin/getconf DARWIN_USER_TEMP_DIR'.

Start a local collection in an empty or existing folder with 'collective create'.
Review hidden files too. Repeat --exclude for exact paths and their contents.
These exclusions are fixed. They do not apply to a directory share.
First use asks separately about protected storage. Registration always needs
a terminal, never --non-interactive. Use 'collective storage init' first
to customize setup.

Storage is separate from the preview. To override the account directory,
repeat --store-dir <absolute-directory> on create and each storage command.
Check with storage status --non-interactive to
forbid prompts. Setup, rotation and retirement always need a terminal.
Stopping or uninstalling never retires storage. Optional init limits:
--logical-limit <bytes|MiB|GiB> and --disk-limit <bytes|MiB|GiB> (1 and 6 GiB).
macOS requires the signed app and Data Protection Keychain. Linux requires
KeePassXC: --keepassxc-bin, --secret-collection-path, --secret-collection-label,
--session-bus. Repeat any --enrollment-file <absolute-file> on reopen.
Never supply a password, key or vault filename as an argument.
Stop the host for backup, restore and reconcile. Have a separate vault
send exactly 32 random bytes then EOF on an inherited private pipe above
fd 2. Use a new key per backup. Keep it separate and test a restore.
Backup accepts --non-interactive. Restore and reconcile require a terminal.
Restore preserves both limits unless overridden. Reconcile compares with
the original account (default location or --known-store-dir <directory>).
";

enum Command {
    Help,
    Version,
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    Local(Operation<'static>),
}

enum CommandError {
    Usage(&'static str),
    UnsupportedCid,
}

const UNAVAILABLE: CommandError =
    CommandError::Usage("Not available in draft preview. No connection attempted.");
const TOR_ONLY: CommandError = CommandError::Usage(
    "Tor-only input unsupported. No connection attempted. Use a compatible client.",
);
const INVALID_LINK: CommandError = CommandError::Usage(
    "Invalid link. Private or Tor-only input unsupported. No connection attempted. Copy the whole quoted public link or use a compatible client.",
);
const JOIN_USAGE: CommandError = CommandError::Usage(
    "Expected 'collective join [--as <alias>] <public-link>'. No connection attempted.",
);
#[cfg(any(target_os = "linux", target_os = "macos"))]
const RENAME_USAGE: CommandError = CommandError::Usage("Expected 'collective rename <old> <new>'.");
#[cfg(any(target_os = "linux", target_os = "macos"))]
const INVALID_ALIAS: &str = "Invalid reader alias. Use 1-32 ASCII letters, digits, '-' or '_', starting with a letter or digit. Avoid device names. No connection attempted.";
#[cfg(any(target_os = "linux", target_os = "macos"))]
const LEAVE_USAGE: CommandError = CommandError::Usage("Expected 'collective leave <alias>'.");
#[cfg(any(target_os = "linux", target_os = "macos"))]
const LS_USAGE: &str =
    "Invalid or unsafe path. Expected 'ls' or 'ls <alias[/path]>'. No connection attempted.";
const OPEN_USAGE: CommandError = CommandError::Usage(
    "Expected 'collective open <public-link> <path>' or 'collective open <alias>/<path>'. No connection attempted.",
);

/// Only a complete token is an option. Never rewrite a link or a component
/// of a qualified path, even when a file is named `--verbose`.
fn take_verbose<T: AsRef<OsStr>>(args: &mut Vec<T>) -> Result<bool, &'static str> {
    let count = args.len();
    args.retain(|arg| arg.as_ref() != "--verbose");
    match count - args.len() {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err("Use --verbose only once. No connection attempted."),
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn share_name(arg: &OsStr) -> Option<String> {
    arg.to_str()
        .filter(|name| link::safe_alias(name))
        .map(String::from)
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
fn parse_share(command: &str, args: &[OsString]) -> Result<Command, CommandError> {
    const SHARE: CommandError = CommandError::Usage(
        "Expected 'collective share [--as <name>] <directory>' or 'collective serve [--as <name>] <directory>'. No connection attempted.",
    );
    const UNSHARE: CommandError = CommandError::Usage(
        "Expected 'collective unshare [name]' or 'collective unserve [name]'. Check 'collective shares' and 'collective status'.",
    );
    const LINK: CommandError = CommandError::Usage("Usage: collective link [--share] <name>");
    if args.iter().any(|arg| arg == "--tor-only") {
        return Err(TOR_ONLY);
    }
    let operation = match command {
        "unshare" | "unserve" => Operation::Unserve(match args {
            [] => None,
            [name] => Some(share_name(name).ok_or(UNSHARE)?),
            _ => return Err(UNSHARE),
        }),
        _ if session::tor_only() => return Err(TOR_ONLY),
        "link" => {
            let (name, explicit) = match args {
                [flag, ..] if flag == "--publication" => {
                    return Err(CommandError::Usage(
                        "Publication citations are not available in 0.1.",
                    ));
                }
                [name] => (name, false),
                [flag, name] if flag == "--share" => (name, true),
                _ => return Err(LINK),
            };
            Operation::Link {
                name: share_name(name).ok_or(LINK)?,
                explicit,
            }
        }
        _ => {
            let (path, name) = match args {
                [path] => (path, None),
                [flag, name, path] | [path, flag, name] if flag == "--as" => {
                    (path, Some(share_name(name).ok_or(SHARE)?))
                }
                _ => return Err(SHARE),
            };
            let input = path.as_encoded_bytes();
            if input.is_empty()
                || input.starts_with(b"-")
                || input.windows(3).any(|part| part == b"://")
                || input.ends_with(b".collective-grant")
                || input.ends_with(b".collective-bundle")
            {
                return Err(SHARE);
            }
            Operation::Serve {
                path: path.into(),
                name,
            }
        }
    };
    Ok(Command::Local(operation))
}

/// Validate the whole invocation before writing anything. Neither results nor
/// diagnostics may include rejected arguments, which can contain private links.
fn parse_command(args: impl Iterator<Item = OsString>) -> Result<(Command, bool), CommandError> {
    const EXTRA: CommandError = CommandError::Usage("This command takes no additional arguments.");
    let mut args: Vec<_> = args.collect();
    let verbose = take_verbose(&mut args).map_err(CommandError::Usage)?;
    let mut args = args.into_iter();
    let command = args.next().ok_or(CommandError::Usage("Missing command."))?;
    let action = match command.to_str() {
        Some("help" | "-h" | "--help") => Command::Help,
        Some("version" | "-V" | "--version") => Command::Version,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("host") => Command::Local(Operation::Start(Owner::Host, &[])),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some(action @ ("share" | "serve" | "unshare" | "unserve" | "link")) => {
            return Ok((parse_share(action, args.as_slice())?, verbose));
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("shares") => Command::Local(Operation::Shares),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("status") => Command::Local(Operation::Status),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some("stop") => Command::Local(Operation::Stop {
            recover_stale: match args.next() {
                None => false,
                Some(flag) if flag == "--recover-stale" => true,
                _ => return Err(EXTRA),
            },
        }),
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        Some(
            "host" | "share" | "serve" | "shares" | "link" | "unshare" | "unserve" | "status"
            | "stop" | "storage" | "create",
        ) => {
            return Err(UNAVAILABLE);
        }
        Some("--tor-only") => return Err(TOR_ONLY),
        Some(action @ ("join" | "rename" | "open" | "ls" | "leave")) => {
            return Ok((parse_reader(action, args)?, verbose));
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Some(action @ ("storage" | "create")) => {
            let command = if action == "create" {
                session::storage::Command::create(args)
            } else {
                session::storage::Command::parse(args)
            }
            .map_err(CommandError::Usage)?;
            return Ok((
                Command::Local(Operation::Storage(Box::new(command))),
                verbose,
            ));
        }
        Some("pin" | "donation") => {
            return Err(UNAVAILABLE);
        }
        _ => return Err(CommandError::Usage("Unknown command or option.")),
    };
    if args.next().is_some() {
        return Err(EXTRA);
    }
    Ok((action, verbose))
}

fn parse_reader(
    action: &str,
    mut args: impl ExactSizeIterator<Item = OsString>,
) -> Result<Command, CommandError> {
    let usage = match action {
        "join" => JOIN_USAGE,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "rename" => RENAME_USAGE,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "ls" => CommandError::Usage(LS_USAGE),
        "open" => OPEN_USAGE,
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        "leave" => LEAVE_USAGE,
        _ => UNAVAILABLE,
    };
    let Some(target) = args.next() else {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if action == "ls" {
            return Ok(Command::Local(Operation::Aliases));
        }
        return Err(usage);
    };
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let (target, requested) = if action == "join" && target == "--as" {
        let alias = args.next().ok_or(JOIN_USAGE)?;
        let alias = alias
            .into_string()
            .ok()
            .filter(|name| link::safe_alias(name))
            .ok_or(CommandError::Usage(INVALID_ALIAS))?;
        (args.next().ok_or(JOIN_USAGE)?, Some(alias))
    } else {
        (target, None)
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
    if !matches!(action, "leave" | "rename") && session::tor_only() {
        return Err(TOR_ONLY);
    }
    match (action, remaining) {
        ("join", 0) | ("open", 1) => {
            let input = target.to_str().ok_or(INVALID_LINK)?;
            match input.parse::<PublicLink>() {
                Err(LinkError::Invalid) => Err(INVALID_LINK),
                Err(LinkError::UnsupportedCid) => Err(CommandError::UnsupportedCid),
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                Ok(link) if action == "join" => {
                    Ok(Command::Local(Operation::Join(Join { link, requested })))
                }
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
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        ("rename", 1) => {
            let action = target
                .to_str()
                .zip(path.as_deref().and_then(OsStr::to_str))
                .and_then(|(old, new)| Action::rename(old, new))
                .ok_or(CommandError::Usage(INVALID_ALIAS))?;
            Ok(Command::Local(Operation::Reader(action)))
        }
        ("join" | "rename", _) => Err(usage),
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        (_, 0) => {
            let invalid = match action {
                "leave" | "ls" => usage,
                _ => CommandError::Usage(
                    "Invalid reader path. Use 'collective ls' to check names. No connection attempted.",
                ),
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
    #[cfg(all(
        feature = "membership-trial",
        any(target_os = "linux", target_os = "macos")
    ))]
    if env::args_os().nth(1).as_deref() == Some(OsStr::new("--membership-trial")) {
        return session::membership_trial::run();
    }
    #[cfg(all(feature = "share-trial", any(target_os = "linux", target_os = "macos")))]
    if env::args_os().nth(1).as_deref() == Some(OsStr::new("--share-trial")) {
        return session::trial::command();
    }
    match parse_command(env::args_os().skip(1)) {
        Ok((Command::Help, verbose)) => {
            let code = write_output(HELP.as_bytes())?;
            if verbose && code == ExitCode::SUCCESS {
                io::stderr().write_all(HELP_DETAILS.as_bytes())?;
            }
            Ok(code)
        }
        Ok((Command::Version, _)) => {
            write_output(concat!("collective ", env!("CARGO_PKG_VERSION"), "\n").as_bytes())
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        Ok((Command::Local(command), verbose)) => {
            finish_session(session::run(command, verbose), verbose)
        }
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
fn finish_session(result: Result<(), session::Error>, verbose: bool) -> io::Result<ExitCode> {
    match result {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(error) => Ok(ExitCode::from(error.report(false, verbose)?)),
    }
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
