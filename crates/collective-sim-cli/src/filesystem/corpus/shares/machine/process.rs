//! Isolated foreground hosts. Never use the account registry, even for
//! status or cleanup. A timeout owns and reaps only its own child.

use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Instant;

use super::{Json, Result, WAIT, cancel, check, pause};

pub(super) struct Running {
    child: Child,
    out: File,
    err: File,
}

pub(super) struct Output {
    pub stdout: String,
    pub stderr: String,
}

fn read(file: &File, offset: u64) -> Result<String> {
    let size = file
        .metadata()?
        .len()
        .checked_sub(offset)
        .ok_or("truncated observation")?;
    check(size <= 1 << 20, "oversized command output")?;
    let mut bytes = vec![0; size as usize];
    file.read_exact_at(&mut bytes, offset)?;
    Ok(String::from_utf8(bytes)?)
}

impl Running {
    pub fn launch(command: &mut Command) -> Result<Self> {
        cancel::check()?;
        let out = tempfile::tempfile()?;
        let err = tempfile::tempfile()?;
        let child = command
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(out.try_clone()?)
            .stderr(err.try_clone()?)
            .spawn()?;
        Ok(Self { child, out, err })
    }

    pub fn review(&mut self) -> Result<String> {
        let start = Instant::now();
        loop {
            let prompt = read(&self.err, 0)?;
            if prompt.ends_with("[y/N] ") {
                check(
                    self.out.metadata()?.len() == 0,
                    "link printed before confirmation",
                )?;
                return Ok(prompt);
            }
            check(
                self.child.try_wait()?.is_none() && start.elapsed() < WAIT,
                "missing share review",
            )?;
            pause()?;
        }
    }

    pub fn confirm(&mut self, yes: bool) -> Result<()> {
        self.child
            .stdin
            .take()
            .ok_or("missing input")?
            .write_all(if yes { b"y\n" } else { b"n\n" })?;
        Ok(())
    }

    pub fn wait(&mut self, code: i32) -> Result<Output> {
        drop(self.child.stdin.take());
        let start = Instant::now();
        loop {
            if let Some(status) = self.child.try_wait()? {
                if status.code() != Some(code) {
                    return Err(
                        format!("unexpected child result {status}, expected exit {code}").into(),
                    );
                }
                return Ok(Output {
                    stdout: read(&self.out, 0)?,
                    stderr: read(&self.err, 0)?,
                });
            }
            check(start.elapsed() < WAIT, "child deadline exceeded")?;
            pause()?;
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

pub(super) struct Host {
    process: Running,
    binary: std::path::PathBuf,
    root: std::path::PathBuf,
}

fn command(binary: &Path, root: &Path) -> Command {
    let mut cmd = Command::new(binary);
    cmd.current_dir(root.parent().expect("trial directory"))
        .arg("--share-trial")
        .arg(root);
    cmd
}

impl Host {
    pub fn start(binary: &Path, root: std::path::PathBuf) -> Result<Self> {
        let mut process = Running::launch(command(binary, &root).arg("host"))?;
        let start = Instant::now();
        while !read(&process.err, 0)?.contains("Foreground host running.") {
            check(
                process.child.try_wait()?.is_none() && start.elapsed() < WAIT,
                "cannot start isolated host; use a share-trial build",
            )?;
            pause()?;
        }
        Ok(Self {
            process,
            binary: binary.to_owned(),
            root,
        })
    }

    pub fn pid(&self) -> u32 {
        self.process.child.id()
    }

    pub fn client(&self, args: &[&str]) -> Result<Running> {
        Running::launch(command(&self.binary, &self.root).args(args))
    }

    pub fn run(&self, args: &[&str]) -> Result<Output> {
        self.client(args)?.wait(0)
    }

    pub fn status(&self) -> Result<(Output, Json)> {
        let offset = self.process.err.metadata()?.len();
        let output = self.run(&["status", "--verbose"])?;
        let activity = read(&self.process.err, offset)?;
        let mut samples = activity
            .lines()
            .filter_map(|l| l.strip_prefix("share-trial-v1 "));
        let sample = Json::parse(samples.next().ok_or("no owner counters")?)?;
        check(samples.next().is_none(), "ambiguous owner sample")?;
        Ok((output, sample))
    }

    pub fn stop(&mut self) -> Result<()> {
        self.run(&["stop"])?;
        let output = self.process.wait(0)?;
        check(
            output.stdout.is_empty()
                && output.stderr.contains("Foreground host ended.")
                && self
                    .run(&["status"])?
                    .stdout
                    .starts_with("Stopped. No host, readers, shares or peer listener."),
            "surviving session or unconfirmed stop",
        )
    }
}
