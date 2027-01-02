//! Foreground, account-only trial. No peer endpoint, persisted settings,
//! arbitrary mount path or automatic attachment.

mod adapter;
mod point;

use std::io::{self, IsTerminal, Write};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fuser::{Config, MountOption, Notifier, Session, SessionACL};
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::process::{getegid, geteuid, getpgrp};
use rustix::termios::{QueueSelector, tcflush, tcgetpgrp};
use signal_hook::consts::{SIGHUP, SIGINT, SIGQUIT, SIGTERM};

use crate::benchmark::Fault;
use crate::{Change, Error, Invalidation, Limits, Snapshot, Status, View};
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

fn review(point: &Point, view: &View, replacement: Option<&Snapshot>) -> io::Result<bool> {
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
    if let Some(replacement) = replacement {
        writeln!(
            out,
            "Only permitted test switch: web to {}",
            replacement.root()
        )?;
    }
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
    point.check_empty()?;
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

fn notify_change(
    view: &View,
    notifier: &Notifier,
    change: Change<'_>,
) -> crate::Result<(u64, u64)> {
    let mut entries = 0;
    let mut inodes = 0;
    view.change(change, |event| {
        match &event {
            Invalidation::Entry(..) => entries += 1,
            Invalidation::Inode(_) => inodes += 1,
        }
        invalidate(notifier, event)
    })?;
    Ok((entries, inodes))
}

fn change(view: &View, notifier: &Notifier, change: Change<'_>) -> io::Result<()> {
    match notify_change(view, notifier, change) {
        Ok((entries, inodes)) => writeln!(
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

/// Valid only inside one reviewed, foreground attachment. Control cannot
/// supply a new root, add a reader, change mode or choose a destination.
pub struct TrialSession<'a> {
    point: &'a Point,
    id: u64,
    view: &'a View,
    next: Option<Snapshot>,
    notifier: &'a Notifier,
    worker: &'a JoinHandle<io::Result<()>>,
}

impl TrialSession<'_> {
    pub fn path(&self) -> &Path {
        Path::new(&self.point.path)
    }

    pub fn check(&self) -> io::Result<()> {
        check_foreground()?;
        if self.worker.is_finished()
            || geteuid().as_raw() != self.view.uid
            || !self
                .point
                .receipt(Some(self.id))?
                .is_some_and(|r| r.restricted)
        {
            return Err(io::Error::other(
                "UNKNOWN: trial stopped or mount identity changed",
            ));
        }
        Ok(())
    }

    pub fn status(&self) -> Status {
        self.view.status()
    }

    pub fn ask(&self, prompt: &str) -> io::Result<String> {
        self.check()?;
        tcflush(io::stdin(), QueueSelector::IFlush)?;
        writeln!(io::stderr(), "{prompt}")?;
        let response = line(Some(self.worker))?;
        if response == "stop" {
            return Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "operator stopped trial",
            ));
        }
        Ok(response)
    }

    pub fn pause(&self, paused: bool) {
        self.view.source(true, paused);
    }

    pub fn rename_photos(&self) -> io::Result<(u64, u64)> {
        notify_change(self.view, self.notifier, Change::Rename("photos", "album"))
            .map_err(io::Error::other)
    }

    pub fn switch_web(&mut self) -> io::Result<(u64, u64)> {
        let next = self
            .next
            .take()
            .ok_or_else(|| io::Error::other("no reviewed replacement"))?;
        notify_change(self.view, self.notifier, Change::Switch("web", next))
            .map_err(io::Error::other)
    }

    pub fn leave_web(&self) -> io::Result<(u64, u64)> {
        notify_change(self.view, self.notifier, Change::Leave("web")).map_err(io::Error::other)
    }
}

/// Returned only after the exact mount and original directory are gone.
pub struct Mounted<T> {
    pub output: T,
    pub id: u64,
    pub uid: u32,
    pub destination: String,
    pub attach: Duration,
    pub teardown: Duration,
    pub final_status: Status,
}

fn mount<T>(
    point: &Point,
    view: &Arc<View>,
    next: Option<Snapshot>,
    work: impl FnOnce(&mut TrialSession<'_>) -> io::Result<T>,
) -> io::Result<Mounted<T>> {
    let start = Instant::now();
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
        let mut session = TrialSession {
            point,
            view,
            id,
            next,
            notifier: &notifier,
            worker: running,
        };
        let result = (|| {
            session.check()?;
            // Synchronize with FUSE_INIT without looking up a single alias.
            let paired = view.lock().trace.is_some();
            if paired && !std::fs::metadata(session.path())?.is_dir() {
                return Err(io::Error::other("UNKNOWN: trial root is not a directory"));
            }
            let attach = start.elapsed();
            let output = work(&mut session)?;
            Ok((output, attach, Instant::now()))
        })();
        if view.status().attached {
            notify_change(view, &notifier, Change::Stop).map_err(io::Error::other)?;
        }
        result
    })();
    detach(point, id, view)?;
    if let Some(worker) = worker {
        worker
            .join()
            .map_err(|_| io::Error::other("FUSE worker failed"))??;
    }
    let (output, attach, teardown) = result?;
    Ok(Mounted {
        output,
        id,
        uid: view.uid,
        destination: point.path.clone(),
        attach,
        teardown: teardown.elapsed(),
        final_status: view.status(),
    })
}

fn owner() -> io::Result<u32> {
    terminal()?;
    let uid = point::environment()?;
    for signal in [SIGINT, SIGHUP, SIGTERM, SIGQUIT] {
        signal_hook::flag::register(signal, &STOP)?;
    }
    Ok(uid)
}

/// The coordinator also stays in the foreground and must not start another
/// child after terminal loss or interruption. This grants no attach consent.
pub fn prepare_trial() -> io::Result<()> {
    owner().map(|_| ())
}

pub fn check_foreground() -> io::Result<()> {
    terminal()?;
    if STOP.load(Ordering::Relaxed) {
        return Err(io::Error::new(
            io::ErrorKind::Interrupted,
            "trial interrupted",
        ));
    }
    Ok(())
}

/// A final observation, not an approval to attach.
pub fn network_observation() -> io::Result<String> {
    check_foreground()?;
    tcflush(io::stdin(), QueueSelector::IFlush)?;
    writeln!(
        io::stderr(),
        "Observed all arms with no live traffic or listeners? Type pass, fail or pending [pending]."
    )?;
    line(None)
}

fn approved<T>(
    view: &Arc<View>,
    next: Option<Snapshot>,
    work: impl FnOnce(&mut TrialSession<'_>) -> io::Result<T>,
) -> io::Result<Option<Mounted<T>>> {
    let point = Point::create(view.uid)?;
    let path = point.path.clone();
    let mut result = review(&point, view, next.as_ref()).and_then(|yes| {
        if !yes {
            return Ok(None);
        }
        mount(&point, view, next, work).map(Some)
    });
    let cleanup_start = Instant::now();
    if let Err(cleanup) = point.remove() {
        let cause = match result {
            Err(error) => format!("{error}; "),
            Ok(_) => String::new(),
        };
        return Err(io::Error::other(format!(
            "UNKNOWN: inspect {path}; {cause}{cleanup}"
        )));
    }
    if let Ok(Some(mounted)) = &mut result {
        mounted.teardown += cleanup_start.elapsed();
    }
    result
}

/// One fresh benchmark arm per process. Never infer consent from a prior
/// arm. Declining returns `None` and does not invoke the callback.
pub fn run_trial<T>(
    web: Snapshot,
    photos: Option<Snapshot>,
    replacement: Option<Snapshot>,
    limits: Limits,
    fault: Option<Fault>,
    trace_requests: bool,
    work: impl FnOnce(&mut TrialSession<'_>) -> io::Result<T>,
) -> io::Result<Option<Mounted<T>>> {
    let uid = owner()?;
    let mut joins = vec![("web", web)];
    if let Some(photos) = photos {
        joins.push(("photos", photos));
    }
    let view =
        Arc::new(View::trial(uid, joins, limits, fault, trace_requests).map_err(io::Error::other)?);
    approved(&view, replacement, work)
}

/// Run only from the separately gated example, with its fixed fixtures.
/// Does not accept an address, input directory, or mount point.
pub fn run(
    web: Snapshot,
    photos: Snapshot,
    replacement: Snapshot,
    limits: Limits,
) -> io::Result<()> {
    let uid = owner()?;
    writeln!(
        io::stderr(),
        "Synthetic source bytes: {} (including switch)",
        web.encoded_bytes() + photos.encoded_bytes() + replacement.encoded_bytes()
    )?;
    let view = Arc::new(
        View::new(uid, vec![("web", web), ("photos", photos)], limits).map_err(io::Error::other)?,
    );
    let result = approved(&view, Some(replacement), |s| {
        supervise(s.view, s.point, s.id, s.next.take(), s.notifier, s.worker)
    })?;
    if result.is_none() {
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
