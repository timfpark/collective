//! One disposable account per owner lifetime. A standalone prompt has a
//! separate share owner; the host owns its own share. Never inherit account
//! selection, join a running preview, or replay a failed control exchange.

use std::fs::Permissions;
use std::io::{ErrorKind, Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use collective_fs::draft::link::PublicLink;
use collective_fs::draft::membership::Limits;
use tempfile::TempDir;

use super::{Arm, Case, Error, Json, Mode, cancel, check, elapsed};

const BODY: usize = 16 << 10;
const WAIT: Duration = Duration::from_secs(3);

pub(super) struct Exchange {
    pub stream: UnixStream,
    pub start: Instant,
}

impl Exchange {
    pub fn send(&mut self, text: &str) -> Result<(), Error> {
        check(text.len() <= BODY, "oversized control request")?;
        self.stream.write_all(&(text.len() as u16).to_be_bytes())?;
        self.stream.write_all(text.as_bytes())?;
        Ok(())
    }

    pub fn frame(&mut self) -> Result<String, Error> {
        let mut length = [0; 2];
        self.stream.read_exact(&mut length)?;
        let n = u16::from_be_bytes(length) as usize;
        check(n <= BODY, "oversized control reply")?;
        let mut body = vec![0; n];
        self.stream.read_exact(&mut body)?;
        Ok(String::from_utf8(body)?)
    }

    pub fn end(&mut self) -> Result<(), Error> {
        check(self.stream.read(&mut [0])? == 0, "trailing control output")
    }

    pub fn finish(mut self) -> Result<String, Error> {
        let reply = self.frame()?;
        self.end()?;
        Ok(reply)
    }
}

pub(super) struct Process {
    child: Child,
    socket: PathBuf,
}

impl Process {
    fn start(
        case: &Case<'_>,
        account: &Path,
        role: &str,
        limits: Limits,
    ) -> Result<(Self, Option<PublicLink>), Error> {
        let child = Command::new(&case.args.owner)
            .env_clear()
            .current_dir(account)
            .args(["--membership-trial", role, case.arm.label()])
            .arg(limits.catalog_bytes.to_string())
            .arg(limits.cache_bytes.to_string())
            .arg(case.work.notices.root.to_text())
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        let mut owner = Self {
            child,
            socket: account.join(role).join("control.sock"),
        };
        let deadline = Instant::now() + WAIT;
        while !owner.socket.try_exists()? {
            if owner.child.try_wait()?.is_some() || Instant::now() >= deadline {
                return Err("trial owner did not start; check the locked release membership-trial build and private temporary directory".into());
            }
            thread::sleep(Duration::from_millis(1));
        }
        let hello = owner.request("hello")?;
        let tag = match role {
            "host" => 0,
            "standalone" => 1,
            _ => 2,
        };
        let prototype = case.arm == Arm::Catalog && role != "share";
        let offer = hello
            .strip_prefix(&format!(
                "SCM1 {} {tag} {prototype} {} {} ",
                owner.pid(),
                limits.catalog_bytes,
                limits.cache_bytes
            ))
            .ok_or("wrong trial protocol, owner, arm or limits")?;
        let link = if role == "standalone" {
            check(offer == "-", "reader started a listener")?;
            None
        } else {
            let link: PublicLink = offer.parse().map_err(|_| "invalid trial share")?;
            check(
                link.root() == &case.work.notices.root && link.name() == "notices",
                "wrong separate offer",
            )?;
            Some(link)
        };
        Ok((owner, link))
    }

    pub fn pid(&self) -> u32 {
        self.child.id()
    }

    pub fn begin(&self, command: &str) -> Result<Exchange, Error> {
        cancel::check()?;
        let start = Instant::now();
        let stream = UnixStream::connect(&self.socket)?;
        stream.set_read_timeout(Some(WAIT))?;
        stream.set_write_timeout(Some(WAIT))?;
        let mut exchange = Exchange { stream, start };
        exchange.send(&format!("SCM1 {command}"))?;
        Ok(exchange)
    }

    pub fn request(&self, command: &str) -> Result<String, Error> {
        self.begin(command)?.finish()
    }

    pub fn stats(&self) -> Result<Json, Error> {
        Ok(Json::parse(&self.request("stats")?)?)
    }

    fn stop(&mut self) -> Result<(), Error> {
        let deadline = Instant::now() + WAIT;
        check(self.request("stop")? == "stopped", "no shutdown receipt")?;
        loop {
            if let Some(status) = self.child.try_wait()? {
                return check(
                    status.success() && !self.socket.try_exists()?,
                    "owner or endpoint not released",
                );
            }
            if Instant::now() >= deadline {
                return Err("owner failed to exit after stop".into());
            }
            thread::yield_now();
        }
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            if let Err(e) = self.child.kill() {
                eprintln!("Could not stop trial owner: {e}");
            }
            if let Err(e) = self.child.wait() {
                eprintln!("Could not reap trial owner: {e}");
            }
        }
    }
}

pub(super) struct Account {
    pub reader: Process,
    pub share: Option<Process>,
    pub offer: PublicLink,
    _dir: TempDir,
}

impl Account {
    pub fn start(case: &Case<'_>, limits: Limits) -> Result<Self, Error> {
        let dir = tempfile::Builder::new()
            .prefix("scm")
            .permissions(Permissions::from_mode(0o700))
            .tempdir()?;
        let root = dir.path().canonicalize()?;
        let (share, standalone) = if case.mode == Mode::Standalone {
            let (share, link) = Process::start(case, &root, "share", limits)?;
            (Some(share), link)
        } else {
            (None, None)
        };
        let (reader, host) = Process::start(case, &root, case.mode.label(), limits)?;
        Ok(Self {
            reader,
            share,
            _dir: dir,
            offer: host.or(standalone).ok_or("missing separate trial share")?,
        })
    }

    pub fn status(&self, count: u32) -> Result<u64, Error> {
        let start = Instant::now();
        let reply = self.reader.request("status")?;
        let (tag, offer) = if let Some(share) = &self.share {
            check(
                share.request("status")? == format!("status 2 0 false 0 {}", self.offer.root()),
                "lost standalone share",
            )?;
            (1, "-".to_owned())
        } else {
            (0, self.offer.root().to_text())
        };
        check(
            reply == format!("status {tag} {count} false 0 {offer}"),
            "wrong status or undrained operation",
        )?;
        Ok(elapsed(start))
    }

    pub fn stop(&mut self) -> Result<u64, Error> {
        let start = Instant::now();
        self.reader.stop()?;
        if let Some(share) = &mut self.share {
            share.stop()?;
        }
        check(
            matches!(
                TcpStream::connect_timeout(&self.offer.peer(), WAIT),
                Err(e) if e.kind() == ErrorKind::ConnectionRefused
            ),
            "share listener survived stop",
        )?;
        Ok(elapsed(start))
    }
}
