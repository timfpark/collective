//! Bounded terminal input for the reader prompt and the calling `share` process.

use std::io::{self, BufRead, Read, Write};
use std::path::Path;
use std::process::ExitCode;

use collective_fs::draft::MAX_PATH_BYTES;
use tokio::sync::mpsc;

use super::{Action, End, Error, Handlers, Rejection, Response, Sessions, Status, open, reader};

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

async fn input() -> Result<Vec<u8>, Error> {
    stdin_lines(true)?
        .recv()
        .await
        .ok_or(Error::Input)?
        .map_err(|_| Error::Input)
}

pub(super) async fn answer() -> Result<String, Error> {
    let line = input().await?;
    if line.len() > MAX_LINE {
        return Err(Error::Input);
    }
    String::from_utf8(line).map_err(|_| Error::Input)
}

pub(super) fn yes(text: &str) -> bool {
    let answer = text.trim_ascii();
    answer.eq_ignore_ascii_case("y") || answer.eq_ignore_ascii_case("yes")
}

pub(super) async fn confirmed() -> Result<bool, Error> {
    let line = input().await?;
    Ok(line.len() <= MAX_LINE && str::from_utf8(&line).is_ok_and(yes))
}

fn help(shortcut: Option<&str>, first_file: Option<&str>, verbose: bool) -> io::Result<()> {
    let mut err = io::stderr().lock();
    if let Some(alias) = shortcut {
        let path = first_file.unwrap_or("<path>");
        writeln!(
            err,
            "ls [path]            List a directory. 'ls' and 'ls {alias}' list the root.\n\
             open <path>          Read a verified file, e.g. open {alias}/{path}\n\
             leave <alias>        'leave {alias}' closes this reader, not a share."
        )?;
    } else {
        writeln!(
            err,
            "ls                   List joined names.\n\
             ls <alias[/path]>    List a directory.\n\
             open <alias>/<path>  Read a verified file.\n\
             leave <alias>        Close one reader, not a share."
        )?;
    }
    writeln!(
        err,
        "join <link>          Add a snapshot. Then include aliases in all paths.\n\
         status               Show sessions. Add --verbose for cache use.\n\
         help                 Show commands. Ctrl-D closes all readers here."
    )?;
    if verbose {
        writeln!(
            err,
            "Use a shell for redirection, 'collective unshare' to withdraw a share,\n\
             or 'collective stop' to end all sessions for this account."
        )?;
    }
    Ok(())
}

fn usage(shortcut: Option<&str>, words: &[&str]) -> io::Result<()> {
    let message: &str = match words {
        ["join", ..] => "Usage: join <link>",
        ["ls", ..] => "Usage: ls [path]",
        ["open", ..] => "Usage: open <path>. Use 'ls' to find a file.",
        ["leave", _] => "Invalid reader alias. Expected 'leave <alias>'.",
        ["leave", ..] if let Some(alias) = shortcut => {
            &format!("Usage: leave <alias>. Type 'leave {alias}' or press Ctrl-D.")
        }
        ["leave", ..] => "Usage: leave <alias>.",
        ["status", ..] => "Usage: status",
        ["help", ..] => "Usage: help",
        _ => "Unknown reader command. Type 'help' for reader commands.",
    };
    writeln!(io::stderr(), "{message} (exit 2)")
}

/// Qualify once, before lookup. A failed explicit path must not be retried
/// under a child that happens to have the same name as the reader.
fn parse_action(shortcut: Option<&str>, words: &[&str]) -> Option<Action> {
    match (shortcut, words) {
        (Some(alias), ["ls"]) => Action::parse("ls", alias),
        (Some(alias), &[verb @ ("ls" | "open"), path]) => {
            let qualified = path.split_once('/').is_some_and(|(name, _)| name == alias);
            if qualified || (verb == "ls" && path == alias) {
                Action::parse(verb, path)
            } else {
                Action::parse(verb, &format!("{alias}/{path}"))
            }
        }
        (_, [verb, target]) => Action::parse(verb, target),
        _ => None,
    }
}

pub(super) async fn run(
    root: &Path,
    sessions: &Sessions<impl Handlers>,
    alias: &str,
    first_file: Option<&str>,
) -> Result<End, Error> {
    let mut lines = stdin_lines(false)?;
    // Keep the original single-reader shortcuts, but never infer a new
    // default from the remaining aliases after a leave.
    let mut shortcut = Some(alias);
    loop {
        write!(io::stderr(), "reader> ")?;
        io::stderr().flush()?;
        let line = lines
            .recv()
            .await
            .ok_or(Error::Input)?
            .map_err(|_| Error::Input)?;
        if line.is_empty() {
            return Ok(End::Eof);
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
        let words = text.split_ascii_whitespace();
        if words.clone().any(|word| word == TOR_ONLY_FLAG) {
            Error::from(Rejection::TorOnly).report(true, sessions.verbose)?;
            continue;
        }
        let mut command: Vec<_> = words.take(4).collect();
        let verbose = match crate::take_verbose(&mut command) {
            Ok(false) if command.is_empty() => continue,
            Ok(detailed) => detailed || sessions.verbose,
            Err(reason) => {
                writeln!(io::stderr(), "{reason} (exit 2)")?;
                continue;
            }
        };
        let result = match command.as_slice() {
            ["help"] => {
                help(shortcut, first_file, verbose)?;
                continue;
            }
            ["join", input] => match sessions.prompt_join(root, input, verbose).await {
                Ok(name) => {
                    if shortcut.is_some_and(|alias| alias != name) {
                        shortcut = None;
                        writeln!(
                            io::stderr(),
                            "Include the alias in all paths. Use 'ls' to list joined names."
                        )?;
                    }
                    continue;
                }
                Err(error) => Err(error),
            },
            ["ls"] if shortcut.is_none() => {
                let readers = sessions.readers.status().await;
                Ok(readers
                    .joined
                    .iter()
                    .flat_map(|r| format!("{}\n", r.alias).into_bytes())
                    .collect())
            }
            ["status"] => match Status::for_reader(root, sessions)
                .await
                .and_then(|status| status.output(verbose))
            {
                Ok(()) => continue,
                Err(error) => Err(error),
            },
            words if let Some(action) = parse_action(shortcut, words) => {
                match sessions.dispatch(&action).await? {
                    Response::Stop => {
                        return Ok(End::Leave {
                            alias: action.alias().to_owned(),
                            verbose,
                        });
                    }
                    Response::Reply(Ok(_)) if matches!(action, Action::Leave(_)) => {
                        match Status::for_reader(root, sessions).await {
                            Ok(status) => {
                                writeln!(io::stderr(), "{}", status.left(action.alias()))?;
                                if verbose {
                                    reader::leave_details()?;
                                }
                                continue;
                            }
                            Err(error) => Err(error),
                        }
                    }
                    Response::File(read) => {
                        match open::output(read, action.target(), "Standalone reader", verbose)
                            .await
                        {
                            Ok(()) => continue,
                            Err(error) => Err(error),
                        }
                    }
                    Response::Reply(reply) => reply.map_err(Error::from),
                    Response::Listing(listing) => listing
                        .map_err(Error::from)
                        .and_then(|listing| listing.output(verbose)),
                }
            }
            ["ls" | "open", _] => Err(Rejection::InvalidPath.into()),
            words => {
                usage(shortcut, words)?;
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
                error.report(true, verbose)?;
            }
        }
    }
}
