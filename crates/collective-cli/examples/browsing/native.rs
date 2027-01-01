//! One explicitly reviewed FUSE attachment per visit, never shared by two
//! cold starts. Application tasks have a separate mount and cost ledger.

mod operator;

use std::ffi::OsString;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::file::MAX_DATA_BYTES;
use collective_mount::benchmark::{Answer, Query};
use collective_mount::{Error, Snapshot, Status, TrialSession, check_foreground, run_trial};
use nix::errno::Errno;
use serde_json::{Value, json};

use super::Result;
use super::measure::{self, Caller, Clock};
use super::plan::{Plan, Visit};

fn declined() -> io::Error {
    io::Error::new(
        io::ErrorKind::Interrupted,
        "declined fresh attachment; human verification pending",
    )
}

fn machine() -> Result<Value> {
    fn property(path: &str, key: &str) -> Result<String> {
        let text = fs::read_to_string(path)?;
        let value = text
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .ok_or("missing machine information")?;
        Ok(value
            .trim()
            .trim_start_matches(':')
            .trim()
            .trim_matches('"')
            .to_owned())
    }
    let mut versions = json!({});
    for tool in [
        "fusermount3",
        "findmnt",
        "ls",
        "stat",
        "cat",
        "dd",
        "python3",
        "fincore",
        "nautilus",
        "gnome-text-editor",
    ] {
        let mut command = if matches!(tool, "nautilus" | "gnome-text-editor") {
            let mut cmd = Command::new("/usr/bin/dpkg-query");
            cmd.args(["-W", tool]);
            cmd
        } else {
            let mut cmd = Command::new(format!("/usr/bin/{tool}"));
            cmd.arg("--version");
            cmd
        };
        versions[tool] = match command.env_clear().output() {
            Ok(out) if out.status.success() => json!(String::from_utf8(out.stdout)?.lines().next()),
            Ok(_) => Value::Null,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Value::Null,
            Err(error) => return Err(error.into()),
        };
    }
    Ok(json!({
        "os_release": property("/etc/os-release", "PRETTY_NAME=")?,
        "kernel": fs::read_to_string("/proc/sys/kernel/osrelease")?.trim(),
        "cpu": property("/proc/cpuinfo", "model name")?,
        "memory_kib": property("/proc/meminfo", "MemTotal:")?.trim_end_matches(" kB").parse::<u64>()?,
        "versions": versions, "fuser": "0.23.0",
        "page_cache_probe": "fincore --bytes --raw --noheadings --output RES -- FILE",
    }))
}

fn child(plan: &Path, args: &[&str], header: &mut Value) -> Result<Value> {
    check_foreground()?;
    let out = Command::new("/proc/self/exe")
        .arg("--run-approved-benchmark")
        .arg(plan)
        .args(args)
        .stdin(Stdio::inherit())
        .stderr(Stdio::inherit())
        .output()?;
    if !out.status.success() {
        header["veto"] = json!(true);
        return Err("worker exited without a verified cleanup receipt; stop and inspect".into());
    }
    let mut reply: Value = serde_json::from_slice(&out.stdout)?;
    if reply["trial_sha256"] != header["plan"]["trial_sha256"] {
        return Err("plan changed between arms".into());
    }
    if let Some(error) = reply["error"].as_str() {
        header["veto"] = reply["veto"].clone();
        return Err(error.to_string().into());
    }
    Ok(reply["row"].take())
}

pub(super) fn collect(
    path: &Path,
    plan: &Plan,
    header: &mut Value,
    mut record: impl FnMut(Value, u64) -> Result<bool>,
) -> Result<()> {
    if cfg!(debug_assertions)
        || header["plan"]["generator"]["debug_assertions"] != false
        || header["plan"]["revision"]
            .as_str()
            .is_none_or(|s| s.ends_with("-dirty"))
    {
        return Err("a clean locked release build is required for native evidence".into());
    }
    collective_mount::prepare_trial()?;
    header["machine"] = machine()?;
    let versions = header["machine"]["versions"]
        .as_object()
        .ok_or("missing tool inventory")?;
    if let Some((tool, _)) = versions
        .iter()
        .find(|(_, v)| v.as_str().is_none_or(str::is_empty))
    {
        return Err(format!("pending human verification: missing {tool} version; no mount").into());
    }
    let tasks = child(path, &["--operator", "tasks"], header)?;
    let failed = tasks["failed"] != false;
    header["operator"] = tasks;
    if failed {
        header["veto"] = json!(true);
        return Err("operator safety check failed".into());
    }
    let pairs = plan.policy["pairs"].as_u64().ok_or("missing pair count")?;
    for pair in 0..pairs {
        let order = if pair % 2 == 0 {
            ["reader", "mount"]
        } else {
            ["mount", "reader"]
        };
        for (i, visit) in plan.visits.iter().enumerate() {
            let request = &plan.workload.requests[visit.steps[0].request_index];
            eprintln!(
                "Pair {}/{pairs}, visit {}/{}: {} {} {}",
                pair + 1,
                i + 1,
                plan.visits.len(),
                request.checkpoint,
                request.operation,
                visit.steps[0].phase
            );
            for arm in order {
                let row = child(path, &["--arm", arm, &i.to_string()], header)?;
                if !record(row, pair)? {
                    header["veto"] = json!(true);
                    return Err("unexpected answer or teardown; stopped before next attach".into());
                }
            }
        }
    }
    let observed = match collective_mount::network_observation()?.as_str() {
        "pass" => "passed",
        "fail" => "failed",
        _ => "pending",
    };
    header["machine"]["all_arms_no_network_or_listeners"] = json!(observed);
    if observed == "failed" {
        header["veto"] = json!(true);
        return Err("unexpected network activity or listener".into());
    }
    Ok(())
}

pub(super) fn worker(document: &Value, plan: &Plan, args: &[OsString]) -> Result<()> {
    if cfg!(debug_assertions)
        || document["generator"]["debug_assertions"] != false
        || document["revision"]
            .as_str()
            .is_none_or(|s| s.ends_with("-dirty"))
    {
        return Err("native worker requires a clean release".into());
    }
    let result = match args {
        [op, tasks] if op == "--operator" && tasks == "tasks" => operator::run(plan),
        [op, arm, index] if op == "--arm" && (arm == "reader" || arm == "mount") => measure::arm(
            plan,
            index.to_str().ok_or("invalid visit")?.parse()?,
            arm == "mount",
        ),
        _ => return Err("invalid benchmark worker arguments".into()),
    };
    let mut reply = json!({"trial_sha256": document["trial_sha256"]});
    match result {
        Ok(row) => reply["row"] = row,
        Err(e) => {
            let interrupted = e
                .downcast_ref::<io::Error>()
                .is_some_and(|e| e.kind() == io::ErrorKind::Interrupted);
            reply["veto"] = json!(!interrupted);
            reply["error"] = json!(e.to_string());
        }
    }
    io::stdout().write_all(&serde_json::to_vec(&reply)?)?;
    Ok(())
}

/// Use d_type, not a per-child stat; keep the kernel's actual order.
fn listing(path: &Path, limit: Option<usize>) -> io::Result<Answer> {
    let mut rows = Vec::new();
    for entry in fs::read_dir(path)?.take(limit.unwrap_or(usize::MAX)) {
        let entry = entry?;
        let kind = entry.file_type()?;
        let kind = if kind.is_dir() {
            EntryKind::Directory
        } else if kind.is_file() {
            EntryKind::File
        } else {
            return Err(io::Error::other("unexpected directory entry"));
        };
        rows.push((
            entry
                .file_name()
                .into_string()
                .map_err(|_| io::Error::other("invalid name"))?,
            kind,
        ));
    }
    Ok(Answer::Listing(rows))
}

fn request(path: &Path, query: Query, clock: &mut Clock) -> io::Result<Answer> {
    match query {
        Query::List(limit) => listing(path, limit),
        Query::Lookup => {
            let info = fs::symlink_metadata(path)?;
            if info.is_file() {
                Ok(Answer::File(info.len()))
            } else if info.is_dir() {
                Ok(Answer::Directory)
            } else {
                Err(io::Error::other("unexpected node kind"))
            }
        }
        Query::Range(range) => {
            let file = File::open(path)?;
            let mut bytes = vec![0; (range.end - range.start) as usize];
            // One true positioned read. A short count is evidence, not an
            // invitation to retry a corrupt or unavailable second part.
            let n = file.read_at(&mut bytes, range.start)?;
            bytes.truncate(n);
            Ok(Answer::Bytes(bytes))
        }
        Query::Read | Query::Playback => {
            let mut file = File::open(path)?;
            let length = file.metadata()?.len();
            if length > 16 << 20 {
                return Err(io::Error::other("unexpected file length"));
            }
            let mut bytes = vec![0; length as usize];
            for window in bytes.chunks_mut(MAX_DATA_BYTES) {
                let mut filled = 0;
                while filled < window.len() {
                    let n = file.read(&mut window[filled..])?;
                    if n == 0 {
                        return Err(io::Error::other("early EOF"));
                    }
                    clock
                        .first_byte
                        .get_or_insert_with(|| clock.start.elapsed());
                    clock.partial_bytes += n;
                    filled += n;
                }
                clock
                    .first_window
                    .get_or_insert_with(|| clock.start.elapsed());
            }
            if file.read(&mut [0])? != 0 {
                return Err(io::Error::other("data beyond verified length"));
            }
            clock.partial_bytes = 0;
            Ok(Answer::Bytes(bytes))
        }
    }
}

impl Caller for TrialSession<'_> {
    fn check(&self) -> Result<()> {
        Ok(self.check()?)
    }

    fn status(&self) -> Status {
        let start = std::time::Instant::now();
        loop {
            let status = self.status();
            if status.active == 0 || start.elapsed() >= Duration::from_secs(5) {
                return status;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn call(&mut self, path: &str, query: Query, clock: &mut Clock) -> Result<Answer, String> {
        request(&self.path().join("web").join(path), query, clock).map_err(|error| {
            match error.raw_os_error().map(Errno::from_raw) {
                Some(Errno::ENOENT) => "absent".into(),
                Some(Errno::EHOSTUNREACH) => "unavailable".into(),
                Some(Errno::EIO)
                    if matches!(self.status().last_failure, Some((_, _, Error::Corrupt))) =>
                {
                    "corrupt".into()
                }
                _ => format!("native:{:?}", error.raw_os_error()),
            }
        })
    }
}

fn page_cache(path: &Path) -> io::Result<Option<u64>> {
    let result = Command::new("/usr/bin/fincore")
        .env_clear()
        .args(["--bytes", "--raw", "--noheadings", "--output", "RES", "--"])
        .arg(path)
        .output();
    match result {
        Ok(out) if out.status.success() => Ok(str::from_utf8(&out.stdout)
            .ok()
            .and_then(|s| s.trim().parse().ok())),
        Ok(_) => Ok(None),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

pub(super) fn arm(plan: &Plan, visit: &Visit, snapshot: Snapshot) -> Result<Value> {
    let mounted = run_trial(
        snapshot,
        None,
        None,
        visit.limits(),
        visit.injection()?,
        true,
        |session| {
            let mut result = measure::measure(plan, visit, session)
                .map_err(|e| io::Error::other(e.to_string()))?;
            session.check()?;
            let mut resident = None;
            if result.row["failed"] == false
                && result.row["steps"]
                    .as_array()
                    .is_some_and(|steps| steps.iter().any(|s| s["actual"]["bytes"].is_number()))
            {
                let target = visit.steps.last().expect("nonempty visit").request_index;
                let path = &plan.workload.requests[target].path;
                resident = page_cache(&session.path().join("web").join(path))?;
                let after = session.status();
                result.row["page_cache_probe"] = measure::costs(Some(&result.last), &after);
                result.last = after;
            }
            result.row["kernel_resident_bytes"] = json!(resident);
            Ok(result)
        },
    )?
    .ok_or_else(declined)?;
    let mut row = mounted
        .output
        .finish(&mounted.final_status, mounted.teardown)?;
    row["attach_ns"] = json!(mounted.attach.as_nanos());
    row["mount_id"] = json!(mounted.id);
    row["uid"] = json!(mounted.uid);
    row["destination"] = json!(mounted.destination);
    Ok(row)
}
