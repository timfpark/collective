//! Bounded terminal input for the reader prompt and the calling `serve` process.

use std::io::{self, BufRead, Read, Write};
use std::path::Path;
use std::process::ExitCode;

use collective_fs::draft::MAX_PATH_BYTES;
use tokio::sync::mpsc;

use super::{Action, Error, Handlers, Rejection, Response, Sessions, Status, open};
use crate::control::Listing;

const MAX_LINE: usize = MAX_PATH_BYTES + 64; // verb, alias, separators and line ending
const TOR_ONLY_FLAG: &str = "--tor-only";

fn read_line(input: &mut impl BufRead) -> io::Result<Vec<u8>> {
    let mut line = Vec::new();
    input
        .take((MAX_LINE + 1) as u64)
        .read_until(b'\n', &mut line)?;
    if line.len() > MAX_LINE && !line.ends_with(b"\n") {
        input.skip_until(b'\n')?;
    }
    Ok(line)
}

// Tokio waits for blocking stdin reads on runtime shutdown. Instead, give
// this process's stdin to a thread holding only a bounded sender. A stop or
// signal can then drain the owner and exit even with an open, idle terminal.
fn stdin_lines(once: bool) -> Result<mpsc::Receiver<io::Result<Vec<u8>>>, Error> {
    let (send, receive) = mpsc::channel(1);
    std::thread::Builder::new()
        .spawn(move || {
            let mut input = io::stdin().lock();
            loop {
                let line = read_line(&mut input);
                let done = !matches!(&line, Ok(bytes) if !bytes.is_empty());
                if send.blocking_send(line).is_err() || done || once {
                    break;
                }
            }
        })
        .map_err(|_| Error::Input)?;
    Ok(receive)
}

pub(super) async fn confirmed() -> Result<bool, Error> {
    let line = stdin_lines(true)?
        .recv()
        .await
        .ok_or(Error::Input)?
        .map_err(|_| Error::Input)?;
    Ok(line.len() <= MAX_LINE
        && str::from_utf8(&line).is_ok_and(|text| {
            let answer = text.trim_ascii();
            answer.eq_ignore_ascii_case("y") || answer.eq_ignore_ascii_case("yes")
        }))
}

fn help(alias: &str, first_file: Option<&str>) -> io::Result<()> {
    // A file named like the policy flag can only be opened with its alias.
    let path = first_file
        .filter(|&name| name != TOR_ONLY_FLAG)
        .unwrap_or("<path>");
    writeln!(
        io::stderr(),
        "Reader commands (paths start at the snapshot root):
  ls [path]       List a directory. 'ls' and 'ls {alias}' list the root.
  open <path>     Read a verified file.
  status          Show cache use and sharing.
  leave <alias>   Close this reader with 'leave {alias}' or Ctrl-D.
  help            Show these commands.
Use a relative path ('open {path}') or include the alias ('open {alias}/{path}').
Use a shell for links, redirection and other commands (see 'collective --help')."
    )
}

fn usage(alias: &str, words: &[&str]) -> io::Result<()> {
    let message: &str = match words {
        ["ls", ..] => "Usage: ls [path]",
        ["open", ..] => "Usage: open <path>. Use 'ls' to find a file.",
        ["leave", _] => "Invalid reader alias. Expected 'leave <alias>'.",
        ["leave", ..] => &format!("Usage: leave <alias>. Type 'leave {alias}' or press Ctrl-D."),
        ["status", ..] => "Usage: status",
        ["help", ..] => "Usage: help",
        _ => "Unknown reader command. Type 'help' for reader commands.",
    };
    writeln!(io::stderr(), "{message} (exit 2)")
}

/// Qualify once, before lookup. A failed explicit path must not be retried
/// under a child that happens to have the same name as the reader.
fn parse_action(alias: &str, words: &[&str]) -> Option<Action> {
    match *words {
        ["ls"] => Action::parse("ls", alias),
        [verb @ ("ls" | "open"), path] => {
            let qualified = path.split_once('/').is_some_and(|(name, _)| name == alias);
            if qualified || (verb == "ls" && path == alias) {
                Action::parse(verb, path)
            } else {
                Action::parse(verb, &format!("{alias}/{path}"))
            }
        }
        ["leave", name] => Action::parse("leave", name),
        _ => None,
    }
}

pub(super) async fn run(
    root: &Path,
    sessions: &Sessions<impl Handlers>,
    alias: &str,
    first_file: Option<&str>,
) -> Result<(), Error> {
    let mut lines = stdin_lines(false)?;
    writeln!(io::stderr(), "Type 'help' for reader commands.")?;
    loop {
        write!(io::stderr(), "reader> ")?;
        io::stderr().flush()?;
        let line = lines
            .recv()
            .await
            .ok_or(Error::Input)?
            .map_err(|_| Error::Input)?;
        if line.is_empty() {
            return Ok(());
        }
        let Some(text) = str::from_utf8(&line)
            .ok()
            .filter(|_| line.len() <= MAX_LINE)
        else {
            writeln!(
                io::stderr(),
                "Invalid reader input. Use one short line of UTF-8 text. (exit 2)"
            )?;
            continue;
        };
        let mut words = text.split_ascii_whitespace();
        let command: Vec<_> = words.clone().take(3).collect();
        let result = match command.as_slice() {
            [] => continue,
            _ if words.any(|word| word == TOR_ONLY_FLAG) => Err(Rejection::TorOnly.into()),
            ["help"] => {
                help(alias, first_file)?;
                continue;
            }
            ["status"] => Status::for_reader(root, sessions)
                .await
                .map(|status| status.display().into_bytes()),
            words if let Some(action) = parse_action(alias, words) => {
                match sessions.dispatch(&action).await? {
                    Response::Stop => return Ok(()),
                    Response::File(read) => {
                        match open::output(read, action.target(), "Standalone reader").await {
                            Ok(()) => continue,
                            Err(error) => Err(error),
                        }
                    }
                    Response::Reply(reply) => reply.map_err(Error::from),
                    Response::Listing(listing) => {
                        listing.map_err(Error::from).and_then(Listing::output)
                    }
                }
            }
            ["ls" | "open", _] => Err(Rejection::InvalidPath.into()),
            words => {
                usage(alias, words)?;
                continue;
            }
        };
        match result {
            Ok(output) => {
                if crate::write_output(&output)? != ExitCode::SUCCESS {
                    writeln!(io::stderr(), "Output failed (exit 1).")?;
                }
            }
            Err(error) => {
                let (code, message) = error.diagnostic();
                writeln!(io::stderr(), "{message} (exit {code})")?;
            }
        }
    }
}
