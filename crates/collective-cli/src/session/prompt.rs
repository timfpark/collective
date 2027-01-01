//! Bounded terminal input for the reader prompt and the calling `share` process.

mod input;

use std::io::{self, BufRead, Read, Write};
use std::path::Path;

use collective_fs::draft::MAX_PATH_BYTES;
use collective_runtime::CancellationToken;
use tokio::sync::oneshot;

use super::{
    Action, End, Error, Handlers, Rejection, Response, Sessions, Status, open, reader, readers,
};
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

async fn single_line() -> Result<Vec<u8>, Error> {
    let (send, receive) = oneshot::channel();
    std::thread::Builder::new()
        .spawn(move || {
            let _ = send.send(read_line(&mut io::stdin().lock()));
        })
        .map_err(|_| Error::Input)?;
    receive
        .await
        .map_err(|_| Error::Input)?
        .map_err(|_| Error::Input)
}

pub(super) async fn answer() -> Result<String, Error> {
    let line = single_line().await?;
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
    let line = single_line().await?;
    Ok(line.len() <= MAX_LINE && str::from_utf8(&line).is_ok_and(yes))
}

struct Directory {
    target: String,
    reader: readers::Watch,
}

impl Directory {
    fn verified(
        readers: &readers::Readers,
        action: &Action,
        listing: Listing,
        verbose: bool,
    ) -> Result<Self, Error> {
        // The listing still holds the read guard, so the name cannot be reused.
        let reader = readers.watch(action.alias())?;
        listing.output(verbose)?;
        Ok(Self {
            target: action.target().into(),
            reader,
        })
    }
}

fn help(directory: &str, readers: &readers::Readers, verbose: bool) -> io::Result<()> {
    let mut err = io::stderr().lock();
    writeln!(err, "join <link>      Add a snapshot without moving.")?;
    if directory.is_empty() {
        let single = readers.single_reader();
        let name = single.as_ref().map_or("<alias>", |r| r.alias.as_str());
        let path = single
            .as_ref()
            .and_then(|r| r.first_file.as_deref())
            .unwrap_or("<path>");
        writeln!(
            err,
            "ls [path]        List joined names, or use 'ls {name}' for its directory.\n\
             cd <directory>   After 'cd {name}', 'ls' lists its files. 'cd /' returns here.\n\
             open <path>      Read a verified file, e.g. open {name}/{path}\n\
             leave <alias>    'leave {name}' closes one reader, not a share."
        )?;
    } else {
        writeln!(
            err,
            "ls [path]        List this directory or a directory below it.\n\
             cd <directory>   Enter a child. 'cd /' returns to the joined names.\n\
             open <path>      Read a verified file relative to /{directory}.\n\
             leave [alias]    'leave' closes {}. Name another reader to close it instead.",
            reader::alias(directory)
        )?;
    }
    writeln!(
        err,
        "status           Show sessions. Add --verbose for cache use.\n\
         help             Show commands. Ctrl-D closes all readers here."
    )?;
    if verbose {
        writeln!(
            err,
            "Use a shell for redirection, 'collective unshare <name>' to withdraw a share,\n\
             or 'collective stop' to end all sessions for this account."
        )?;
    }
    Ok(())
}

fn usage(directory: &str, readers: &readers::Readers, words: &[&str]) -> io::Result<()> {
    let message: &str = match words {
        ["join", ..] => "Usage: join <link>",
        ["ls", ..] => "Usage: ls [path]",
        ["cd", ..] => "Usage: cd <directory>. Use 'cd /' to return to the joined names.",
        ["open", ..] => "Usage: open <path>. Use 'ls' to find a file.",
        ["leave", _] => "Invalid reader alias. Expected 'leave <alias>'.",
        ["leave", ..] if !directory.is_empty() => "Usage: leave [alias].",
        ["leave", ..] if let Some(reader) = readers.single_reader() => &format!(
            "Usage: leave <alias>. Type 'leave {}' or press Ctrl-D.",
            reader.alias
        ),
        ["leave", ..] => "Usage: leave <alias>.",
        ["status", ..] => "Usage: status",
        ["help", ..] => "Usage: help",
        _ => "Unknown reader command. Type 'help' for reader commands.",
    };
    writeln!(io::stderr(), "{message} (exit 2)")
}

/// Qualify exactly once, before checking the whole path inside the snapshot.
/// Even a child named like another reader is relative to this directory.
fn parse_action(directory: &str, words: &[&str]) -> Option<Action> {
    match words {
        ["leave"] => Action::parse("leave", reader::alias(directory)),
        ["leave", name] => Action::parse("leave", name),
        ["ls"] => Action::parse("ls", directory),
        &[verb @ ("cd" | "ls" | "open"), path] => {
            let verb = if verb == "cd" { "ls" } else { verb };
            if directory.is_empty() {
                Action::parse(verb, path)
            } else {
                Action::parse(verb, &format!("{directory}/{path}"))
            }
        }
        _ => None,
    }
}

pub(super) async fn run(root: &Path, sessions: &Sessions<impl Handlers>) -> Result<End, Error> {
    let mut lines = input::Lines::start()?;
    let mut current: Option<Directory> = None;
    loop {
        let (directory, closing) = match &current {
            None => ("", CancellationToken::new()),
            Some(dir) => {
                let Some(cancel) = dir.reader.active().await else {
                    lines.discard()?;
                    writeln!(
                        io::stderr(),
                        "\nLeft {}. Returned to /.",
                        reader::alias(&dir.target)
                    )?;
                    current = None;
                    continue;
                };
                (dir.target.as_str(), cancel)
            }
        };
        write!(io::stderr(), "[/{directory}] reader> ")?;
        io::stderr().flush()?;
        let line = tokio::select! {
            biased;
            () = closing.cancelled() => continue,
            line = lines.next() => line?,
        };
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
                help(directory, &sessions.readers, verbose)?;
                continue;
            }
            ["join", input] => {
                sessions
                    .prompt_join(root, input, directory.is_empty(), verbose)
                    .await
            }
            ["ls"] if directory.is_empty() => sessions.readers.status().await.list(),
            ["cd", "/"] => {
                current = None;
                continue;
            }
            ["status"] => Status::for_reader(root, sessions)
                .await
                .and_then(|status| status.output(verbose)),
            words if let Some(action) = parse_action(directory, words) => {
                match sessions.dispatch(&action).await? {
                    Response::Stop(Ok(_)) => {
                        return Ok(End::Leave {
                            alias: action.alias().to_owned(),
                            verbose,
                        });
                    }
                    Response::Reply(Ok(_)) if matches!(action, Action::Leave(_)) => {
                        if action.alias() == reader::alias(directory) {
                            lines.discard()?;
                            current = None;
                        }
                        match Status::for_reader(root, sessions).await {
                            Ok(status) => {
                                writeln!(io::stderr(), "{}", status.left(action.alias()))?;
                                if verbose {
                                    reader::leave_details()?;
                                }
                                Ok(())
                            }
                            Err(error) => Err(error),
                        }
                    }
                    Response::File(read) => {
                        open::output(read, action.target(), "Standalone reader", verbose).await
                    }
                    Response::Reply(Err(reason))
                    | Response::Listing(Err(reason))
                    | Response::Stop(Err(reason)) => Err(reason.into()),
                    Response::Reply(Ok(_)) => Err(Error::Unknown),
                    Response::Listing(Ok(listing)) if words[0] == "cd" => {
                        Directory::verified(&sessions.readers, &action, listing, verbose)
                            .map(|dir| current = Some(dir))
                    }
                    Response::Listing(Ok(listing)) => listing
                        .output(verbose)
                        .and_then(|bytes| crate::write_stdout(&bytes).map_err(|_| Error::Output)),
                }
            }
            ["cd" | "ls" | "open", _] => Err(Rejection::InvalidPath.into()),
            words => {
                usage(directory, &sessions.readers, words)?;
                continue;
            }
        };
        if let Err(error) = result {
            error.report(true, verbose)?;
        }
    }
}
