//! Foreground, account-only trial. No peer endpoint, persisted settings,
//! arbitrary mount path or automatic attachment.

mod adapter;
mod point;

use std::io::{self, IsTerminal, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};

use fuser::{Config, MountOption, Notifier, Session, SessionACL};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::process::{getegid, geteuid, getpgrp};
use rustix::termios::{QueueSelector, tcflush, tcgetpgrp};
use signal_hook::consts::{SIGHUP, SIGINT, SIGQUIT, SIGTERM};

use crate::{Change, Error, Invalidation, Limits, Snapshot, View};
use adapter::{Adapter, invalidate};
use point::Point;

static STOP: AtomicBool = AtomicBool::new(false);

fn terminal() -> io::Result<()> {
    if !io::stdin().is_terminal()
        || !io::stderr().is_terminal()
        || tcgetpgrp(io::stdin())? != getpgrp()
    {
        return Err(io::Error::other("requires the foreground terminal"));
    }
    Ok(())
}

fn line(worker: Option<&JoinHandle<io::Result<()>>>) -> io::Result<String> {
    let input = io::stdin();
    let timeout = Timespec {
        tv_sec: 0,
        tv_nsec: 100_000_000,
    };
    let mut fds = [PollFd::new(&input, PollFlags::IN)];
    loop {
        if STOP.load(Ordering::Relaxed) {
            return Ok("stop".into());
        }
        if worker.is_some_and(JoinHandle::is_finished) {
            return Err(io::Error::other("UNKNOWN: FUSE session ended"));
        }
        match poll(&mut fds, Some(&timeout)) {
            Err(rustix::io::Errno::INTR) | Ok(0) => continue,
            Err(error) => return Err(error.into()),
            Ok(_) => {}
        }
        if fds[0].revents() != PollFlags::IN {
            return Ok("stop".into());
        }
        let mut buf = [0; 128];
        let n = rustix::io::read(&input, &mut buf[..])?;
        if n == 0 {
            return Ok("stop".into());
        }
        return str::from_utf8(&buf[..n])
            .ok()
            .and_then(|s| s.strip_suffix('\n'))
            .map(str::to_owned)
            .ok_or_else(|| io::Error::other("invalid trial input"));
    }
}

fn review(point: &Point, view: &View, replacement: &Snapshot) -> io::Result<bool> {
    point.check_empty()?;
    let selected = view.status().joins;
    tcflush(io::stdin(), QueueSelector::IFlush)?;
    let mut out = io::stderr().lock();
    writeln!(
        out,
        "DRAFT PUBLIC | Synthetic trial only | PID {} UID {}",
        std::process::id(),
        view.uid
    )?;
    writeln!(out, "Temporary read-only view: {}", point.path)?;
    for (name, root) in &selected {
        writeln!(out, "{name} at {root}")?;
    }
    writeln!(
        out,
        "Only permitted test switch: web to {}",
        replacement.root()
    )?;
    let mode = if view.limits.offline {
        "Offline: cached objects only"
    } else {
        "Bounded on-demand reads from the in-memory source"
    };
    writeln!(
        out,
        "{mode}. No peer traffic, listener, sharing or donation."
    )?;
    writeln!(out, "Trial limits: {:?}", view.limits)?;
    writeln!(
        out,
        "Apps on this account can keep copies. Ends on unmount, last leave or owner exit."
    )?;
    writeln!(
        out,
        "Confirm separate authorization on this disposable Ubuntu 24.04 desktop. Attach? [y/N]"
    )?;
    drop(out);
    if line(None)? != "y" {
        return Ok(false);
    }
    terminal()?;
    if geteuid().as_raw() != view.uid
        || view.status().joins != selected
        || STOP.load(Ordering::Relaxed)
    {
        return Err(io::Error::other("review changed or interrupted"));
    }
    Ok(true)
}

fn status(point: &Point, id: u64, view: &View) -> io::Result<()> {
    let state = view.status();
    let mut out = io::stderr().lock();
    writeln!(
        out,
        "Trial PID {} UID {} mount ID {id} at {}",
        std::process::id(),
        view.uid,
        point.path
    )?;
    for (name, root) in &state.joins {
        writeln!(out, "{name} at {root}")?;
    }
    writeln!(
        out,
        "attached={} source_connected={} paused={} active={} nodes={} handles={} cache={} bookkeeping={}",
        state.attached,
        state.connected,
        state.paused,
        state.active,
        state.nodes,
        state.handles,
        state.cache_bytes,
        state.bookkeeping
    )?;
    writeln!(out, "Modeled wire; userspace totals: {:?}", state.counters)?;
    if let Some((name, root, error)) = &state.last_failure {
        writeln!(out, "Last reader failure: {name} at {root}: {error}")?;
    }
    Ok(())
}

fn change(view: &View, notifier: &Notifier, change: Change<'_>) -> io::Result<()> {
    let mut entries = 0;
    let mut inodes = 0;
    let result = view.change(change, |event| {
        match &event {
            Invalidation::Entry(..) => entries += 1,
            Invalidation::Inode(_) => inodes += 1,
        }
        invalidate(notifier, event)
    });
    match result {
        Ok(()) => writeln!(
            io::stderr(),
            "Invalidations: entries={entries} inodes={inodes}"
        ),
        Err(error @ Error::Invalidation) => Err(io::Error::other(error)),
        Err(error) => writeln!(io::stderr(), "Refused: {error}"),
    }
}

fn supervise(
    view: &View,
    point: &Point,
    id: u64,
    mut next: Option<Snapshot>,
    notifier: &Notifier,
    worker: &JoinHandle<io::Result<()>>,
) -> io::Result<()> {
    status(point, id, view)?;
    writeln!(
        io::stderr(),
        "status | pause | resume | unplug | rename photos album | switch web | leave NAME | unmount | stop"
    )?;
    while view.status().attached {
        let line = line(Some(worker))?;
        match line.as_str() {
            "status" => {}
            "pause" => view.source(true, true),
            "resume" => view.source(true, false),
            "unplug" => view.source(false, false),
            "rename photos album" => change(view, notifier, Change::Rename("photos", "album"))?,
            "switch web" if next.is_some() => {
                change(
                    view,
                    notifier,
                    Change::Switch("web", next.take().expect("one switch")),
                )?;
            }
            "unmount" => change(view, notifier, Change::Unmount)?,
            "stop" => change(view, notifier, Change::Stop)?,
            _ => match line.strip_prefix("leave ") {
                Some(name) => change(view, notifier, Change::Leave(name))?,
                None => writeln!(io::stderr(), "Unsupported trial action.")?,
            },
        }
        status(point, id, view)?;
    }
    Ok(())
}

fn detach(point: &Point, id: u64, view: &View) -> io::Result<()> {
    loop {
        match point.detach(id) {
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                writeln!(
                    io::stderr(),
                    "{error}. Close files and mappings, leave the directory. Retry with 'unmount'."
                )?;
                loop {
                    match line(None)?.as_str() {
                        "unmount" => break,
                        "status" => status(point, id, view)?,
                        "stop" => return Err(error),
                        _ => writeln!(io::stderr(), "Access closed. Use status, unmount or stop.")?,
                    }
                }
            }
            result => return result,
        }
    }
}

fn mount(point: &Point, view: &Arc<View>, replacement: Snapshot) -> io::Result<()> {
    let fd = point.attach();
    // Even a failed descriptor handoff can leave a mounted filesystem.
    let Some(receipt) = point.receipt(None)? else {
        return Err(fd
            .err()
            .unwrap_or_else(|| io::Error::other("UNKNOWN: no mount receipt")));
    };
    let id = receipt.id;
    let mut worker = None;
    let result = (|| {
        writeln!(io::stderr(), "Mount ID {id} at {}", point.path)?;
        let fd = fd?;
        if !receipt.restricted {
            return Err(io::Error::other("required mount flags not confirmed"));
        }
        let mut config = Config::default();
        config.acl = SessionACL::Owner;
        config.mount_options = vec![
            MountOption::DefaultPermissions,
            MountOption::RO,
            MountOption::NoDev,
            MountOption::NoSuid,
            MountOption::NoExec,
            MountOption::NoAtime,
        ];
        config.n_threads = Some(3); // Two active readers plus interrupt and overload handling.
        let adapter = Adapter {
            view: view.clone(),
            gid: getegid().as_raw(),
        };
        let session = Session::from_fd(adapter, fd, SessionACL::Owner, config)?;
        let notifier = session.notifier();
        let running = worker.insert(thread::Builder::new().spawn(move || session.run())?);
        let result = supervise(view, point, id, Some(replacement), &notifier, running);
        if view.status().attached {
            change(view, &notifier, Change::Stop)?;
        }
        result
    })();
    detach(point, id, view)?;
    if let Some(worker) = worker {
        worker
            .join()
            .map_err(|_| io::Error::other("FUSE worker failed"))??;
    }
    result
}

/// Run only from the separately gated example, with its fixed fixtures.
/// Does not accept an address, input directory, or mount point.
pub fn run(
    web: Snapshot,
    photos: Snapshot,
    replacement: Snapshot,
    limits: Limits,
) -> io::Result<()> {
    terminal()?;
    let uid = point::environment()?;
    for signal in [SIGINT, SIGHUP, SIGTERM, SIGQUIT] {
        signal_hook::flag::register(signal, &STOP)?;
    }
    writeln!(
        io::stderr(),
        "Synthetic source bytes: {} (including switch)",
        web.encoded_bytes() + photos.encoded_bytes() + replacement.encoded_bytes()
    )?;
    let view = Arc::new(
        View::new(uid, vec![("web", web), ("photos", photos)], limits).map_err(io::Error::other)?,
    );
    let point = Point::create(uid)?;
    let path = point.path.clone();
    let result = review(&point, &view, &replacement).and_then(|approved| {
        if !approved {
            return Ok(false);
        }
        mount(&point, &view, replacement)?;
        Ok(true)
    });
    if let Err(cleanup) = point.remove() {
        let cause = match result {
            Err(error) => format!("{error}; "),
            Ok(_) => String::new(),
        };
        return Err(io::Error::other(format!(
            "UNKNOWN: inspect {path}; {cause}{cleanup}"
        )));
    }
    if !result? {
        return writeln!(io::stderr(), "Declined. No mount.");
    }
    writeln!(io::stderr(), "Detached. Original empty directory removed.")?;
    let joins = view.status().joins;
    if !joins.is_empty() {
        writeln!(
            io::stderr(),
            "Trial owner still holds {} joins. Use status or stop.",
            joins.len()
        )?;
        while line(None)? != "stop" {
            for (name, root) in &joins {
                writeln!(io::stderr(), "Detached. Still joined {name} at {root}.")?;
            }
        }
        view.change(Change::Stop, |_| Ok(()))
            .map_err(io::Error::other)?;
    }
    Ok(())
}
