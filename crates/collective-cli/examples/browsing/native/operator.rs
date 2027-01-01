//! Untimed application and lifecycle checks. Never infer an operator's
//! observations from the success of a subprocess or absence of FUSE calls.

use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::process::Command;

use collective_fs::draft::directory::EntryKind;
use collective_mount::benchmark::Answer;
use collective_mount::{Error, Limits, Snapshot, TrialSession, run_trial};
use nix::errno::Errno;
use serde_json::{Value, json};

use super::super::measure::{answer, costs};
use super::super::plan::{Plan, Request};
use super::{Result, declined};

const PASS: &str = "passed";
const FAIL: &str = "failed";
const PENDING: &str = "pending";

fn outcome(ok: bool) -> &'static str {
    if ok { PASS } else { FAIL }
}

fn question<'a>(plan: &'a Plan, checkpoint: &str, operation: &str) -> io::Result<&'a Request> {
    plan.workload
        .requests
        .iter()
        .find(|q| q.checkpoint == checkpoint && q.operation == operation)
        .ok_or_else(|| io::Error::other("operator question missing"))
}

fn checked_output(command: &mut Command) -> io::Result<Vec<u8>> {
    let output = command.env_clear().output()?;
    if !output.status.success() {
        return Err(io::Error::other("native trial tool failed"));
    }
    Ok(output.stdout)
}

fn tools(session: &TrialSession<'_>, plan: &Plan, path: &Path) -> io::Result<bool> {
    let ls = |path: &Path| {
        checked_output(
            Command::new("/usr/bin/ls")
                .args(["-1U", "--color=never", "--"])
                .arg(path),
        )
    };
    if ls(session.path())? != b"photos\nweb\n" {
        return Ok(false);
    }
    let album = question(plan, "album", "album_listing")?;
    let names = ls(&session.path().join("photos").join(&album.path))?;
    let names = str::from_utf8(&names)
        .map_err(io::Error::other)?
        .lines()
        .map(|name| (name.to_owned(), EntryKind::File))
        .collect();
    let post = question(plan, "blog", "blog_post")?;
    let stat = checked_output(
        Command::new("/usr/bin/stat")
            .args(["-c", "%F %a %s", "--"])
            .arg(path),
    )?;
    let data = checked_output(Command::new("/usr/bin/cat").arg("--").arg(path))?;
    let dd = |skip: usize| {
        checked_output(
            Command::new("/usr/bin/dd")
                .arg(format!("if={}", path.display()))
                .args(["bs=1", "count=3", "status=none"])
                .arg(format!("skip={skip}")),
        )
    };
    Ok(answer(Answer::Listing(names)) == album.expected
        && stat == format!("regular file 400 {}\n", data.len()).as_bytes()
        && data.len() >= 4
        && dd(1)? == data[1..4]
        && dd(data.len())?.is_empty()
        && answer(Answer::Bytes(data)) == post.expected)
}

// The existing trial verifier uses Python's safe mmap interface. Compare
// both mappings against the independent byte oracle, not just each other.
const MMAP: &str = r#"
import errno, mmap, sys
with open(sys.argv[1], 'rb') as f:
    for flags in (mmap.MAP_PRIVATE, mmap.MAP_SHARED):
        with mmap.mmap(f.fileno(), 0, flags, mmap.PROT_READ) as m:
            sys.stdout.buffer.write(m[:])
    try:
        mmap.mmap(f.fileno(), 0, mmap.MAP_SHARED, mmap.PROT_WRITE)
    except OSError as e:
        if e.errno not in (errno.EACCES, errno.EROFS):
            raise
    else:
        raise AssertionError('writable shared mapping')
"#;

fn mappings(path: &Path, post: &Request) -> io::Result<bool> {
    let bytes = checked_output(
        Command::new("/usr/bin/python3")
            .args(["-I", "-B", "-c", MMAP])
            .arg(path),
    )?;
    let (private, shared) = bytes.split_at(bytes.len() / 2);
    Ok(private == shared && answer(Answer::Bytes(private.to_vec())) == post.expected)
}

fn denied(path: &Path) -> bool {
    matches!(
        OpenOptions::new()
            .write(true)
            .open(path)
            .err()
            .and_then(|e| e.raw_os_error())
            .map(Errno::from_raw),
        Some(Errno::EACCES | Errno::EROFS)
    )
}

fn challenge(session: &TrialSession<'_>, prompt: &str) -> io::Result<&'static str> {
    Ok(
        match session
            .ask(&format!("{prompt} Type pass, fail or pending [pending]."))?
            .as_str()
        {
            "pass" => PASS,
            "fail" => FAIL,
            _ => PENDING,
        },
    )
}

fn interrupt(session: &TrialSession<'_>, plan: &Plan) -> io::Result<&'static str> {
    let path = session
        .path()
        .join("photos")
        .join(&question(plan, "album", "photo_read")?.path);
    let before = session.status();
    session.pause(true);
    let result = challenge(
        session,
        &format!(
            "Terminal B: cat -- '{}' and press Ctrl-C within five seconds while stalled. No output?",
            path.display()
        ),
    );
    session.pause(false);
    let after = session.status();
    let reported = result?;
    if reported != PASS {
        return Ok(reported);
    }
    Ok(outcome(
        after.active == 0
            && after.resident == before.resident
            && after.counters.interrupts > before.counters.interrupts
            && after.counters.source_requests > before.counters.source_requests
            && after.counters.delivered_bytes == before.counters.delivered_bytes
            && matches!(after.last_failure, Some((_, _, Error::Interrupted))),
    ))
}

fn gui(session: &TrialSession<'_>, prompt: &str, task: &mut Value) -> io::Result<&'static str> {
    let response = session.ask(&format!(
        "{prompt} Close the application. Enter 'pass METADATA THUMBNAILS INDEX ATTEMPTED_WRITES PEAK_RSS_KIB' with observed counts, 'fail', or 'pending' if any count or outcome is unknown [pending]."))?;
    let fields: Vec<_> = response.split_ascii_whitespace().collect();
    if fields.first() == Some(&"fail") {
        return Ok(FAIL);
    }
    if let ["pass", metadata, thumbnails, index, writes, peak] = fields.as_slice()
        && let (Ok(metadata), Ok(thumbnails), Ok(index), Ok(writes), Ok(peak)) = (
            metadata.parse::<u64>(),
            thumbnails.parse::<u64>(),
            index.parse::<u64>(),
            writes.parse::<u64>(),
            peak.parse::<u64>(),
        )
        && peak > 0
    {
        task["probes"] = json!({"metadata": metadata, "thumbnails": thumbnails, "index": index, "attempted_writes": writes});
        task["application_peak_rss_kib"] = json!(peak);
        return Ok(PASS);
    }
    Ok(PENDING)
}

fn invalidate(
    session: &mut TrialSession<'_>,
    plan: &Plan,
    path: &Path,
    task: &mut Value,
) -> io::Result<bool> {
    let original = &question(plan, "blog", "blog_post")?.expected;
    let corrected = &question(plan, "correction", "blog_post")?.expected;
    let old = File::open(path)?;
    let read = |file: &File| -> io::Result<Value> {
        let mut data = vec![0; 64 << 10];
        let n = file.read_at(&mut data, 0)?;
        data.truncate(n);
        Ok(answer(Answer::Bytes(data)))
    };
    if read(&old)? != *original {
        return Ok(false);
    }
    let rename = session.rename_photos()?;
    if !fs::metadata(session.path().join("photos"))
        .is_err_and(|e| e.kind() == io::ErrorKind::NotFound)
        || !session.path().join("album").is_dir()
    {
        return Ok(false);
    }
    let switch = session.switch_web()?;
    let reads = session.status().counters.reads;
    if read(&old)? != *original || session.status().counters.reads == reads {
        return Ok(false);
    }
    let new = File::open(path)?;
    if read(&new)? != *corrected {
        return Ok(false);
    }
    let leave = session.leave_web()?;
    task["entry_invalidations"] = json!(rename.0 + switch.0 + leave.0);
    task["inode_invalidations"] = json!(rename.1 + switch.1 + leave.1);
    let stale = |file: &File| {
        matches!(
            file.read_at(&mut [0], 0)
                .err()
                .and_then(|e| e.raw_os_error())
                .map(Errno::from_raw),
            Some(Errno::ESTALE | Errno::EIO)
        )
    };
    Ok(stale(&old)
        && stale(&new)
        && session.path().join("album").is_dir()
        && fs::metadata(path).is_err_and(|e| e.kind() == io::ErrorKind::NotFound))
}

fn tasks(session: &mut TrialSession<'_>, plan: &Plan) -> io::Result<Vec<Value>> {
    let post = question(plan, "blog", "blog_post")?;
    let path = session.path().join("web").join(&post.path);
    let mut rows = Vec::new();
    for (name, command) in [
        (
            "gnu_tools",
            "ls -1U --color=never -- VIEW; ls -1U --color=never -- VIEW/photos/photos/coast; stat -c '%F %a %s' -- POST; cat -- POST; dd if=POST bs=1 count=3 status=none skip=1 and skip=EOF",
        ),
        (
            "mmap",
            "python3 -I -B: PROT_READ private/shared; reject writable shared",
        ),
        (
            "write_denied",
            "open post O_WRONLY without creation or truncation",
        ),
        (
            "interruption",
            "cat -- VIEW/photos/photos/coast/photo-032.jpg; interrupt paused source with Ctrl-C",
        ),
        ("gnome_files", "GNOME Files: browse photos/photos/coast"),
        (
            "gnome_text_editor",
            "GNOME Text Editor: read web/blog/posts/hello-world.html without saving",
        ),
        (
            "alias_root_leave",
            "rename photos album; switch web during open; leave web; fault both old handles",
        ),
        (
            "account_isolation",
            "approved second account: ls trial root denied",
        ),
        (
            "busy_crash_recovery",
            "separate approved interrupted-owner, busy detach and stale mapping checks",
        ),
        (
            "no_network_or_listeners",
            "observe no live traffic or listeners",
        ),
    ] {
        session.check()?;
        let before = session.status();
        let mut task = json!({"task": name, "command": command});
        let result = match name {
            "gnu_tools" => tools(session, plan, &path).map(outcome),
            "mmap" => mappings(&path, post).map(outcome),
            "write_denied" => Ok(outcome(denied(&path))),
            "interruption" => interrupt(session, plan),
            "gnome_files" | "gnome_text_editor" => gui(session, command, &mut task),
            "alias_root_leave" => invalidate(session, plan, &path, &mut task).map(outcome),
            _ => challenge(session, command),
        };
        let status = match result {
            Ok(status) => status,
            Err(e) if e.kind() == io::ErrorKind::Interrupted => return Err(e),
            Err(e) => {
                task["error"] = json!(e.to_string());
                if e.kind() == io::ErrorKind::NotFound && matches!(name, "gnu_tools" | "mmap") {
                    PENDING
                } else {
                    FAIL
                }
            }
        };
        task["outcome"] = json!(status);
        task["costs"] = costs(Some(&before), &session.status());
        rows.push(task);
        if status == FAIL {
            break;
        }
    }
    Ok(rows)
}

pub(super) fn run(plan: &Plan) -> Result<Value> {
    let load = |id: &str| -> Result<Snapshot> {
        let index = plan
            .snapshots
            .iter()
            .position(|r| r.id == id)
            .ok_or("missing operator fixture")?;
        Ok(plan.source(index)?.snapshot)
    };
    let (web, photos, replacement) = (load("blog")?, load("album")?, load("correction")?);
    let mut report = json!({
        "web": web.root().to_text(), "photos": photos.root().to_text(),
        "replacement": replacement.root().to_text(),
    });
    let mounted = run_trial(
        web,
        Some(photos),
        Some(replacement),
        Limits::default(),
        None,
        false,
        |s| tasks(s, plan),
    )?
    .ok_or_else(declined)?;
    report["failed"] = json!(mounted.output.iter().any(|t| t["outcome"] == FAIL));
    report["tasks"] = Value::Array(mounted.output);
    report["mount_id"] = json!(mounted.id);
    report["uid"] = json!(mounted.uid);
    report["destination"] = json!(mounted.destination);
    report["cleaned"] = json!(!mounted.final_status.attached && mounted.final_status.active == 0);
    report["totals"] = costs(None, &mounted.final_status);
    Ok(report)
}
