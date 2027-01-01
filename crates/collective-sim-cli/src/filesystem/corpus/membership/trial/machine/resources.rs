//! Sample quiescent owners. Disconnect control before external inspection.
//! Neither RSS nor the catalog's admission charges are a heap profiler.

use std::io::Read;
use std::path::Path;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use super::process::{Account, Process};
use super::{Arm, Error, Json, check, measure, object};

pub(super) const LIVE: u64 = 2048;
pub(super) const RESIDENT: u64 = 4096;
pub(super) const RSS_LIMIT: u64 = 4 << 30;
pub(super) const TIME_LIMIT: Duration = Duration::from_secs(30 * 60);

pub(super) fn field<'a>(j: &'a Json, key: &str) -> Result<&'a Json, Error> {
    j.as_object()
        .and_then(|m| m.get(key))
        .ok_or_else(|| format!("missing owner field: {key}").into())
}

pub(super) fn number(j: &Json, key: &str) -> Result<u64, Error> {
    field(j, key)?
        .as_u64()
        .ok_or_else(|| format!("invalid owner count: {key}").into())
}

pub(super) fn reader(stats: &Json) -> Result<&Json, Error> {
    field(stats, "reader")
}

pub(super) fn drained(stats: &Json, count: u32) -> Result<(), Error> {
    let r = reader(stats)?;
    check(
        number(r, "joined")? == count as u64
            && number(r, "reads")? == 0
            && number(r, "leaving")? == 0
            && field(r, "joining")? == &Json::Bool(false)
            && number(r, "pins")? == 0,
        "membership drift or outstanding work",
    )?;
    if field(r, "catalog_bytes")? != &Json::Null {
        for key in ["work_bytes", "in_flight", "reserved_bytes"] {
            check(number(r, key)? == 0, "outstanding catalog work")?;
        }
    }
    if count == 0 {
        for key in ["raw_bytes", "objects", "claims"] {
            check(number(r, key)? == 0, "cache survived final leave")?;
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Descriptors {
    open: u64,
    connections: u64,
    listeners: u64,
}

#[cfg(target_os = "macos")]
fn descriptors(pid: u32) -> Option<Descriptors> {
    let result = Command::new("/usr/sbin/lsof")
        .args(["-nP", "-Ts", "-p", &pid.to_string(), "-FftT"])
        .output()
        .ok()?;
    if !result.status.success() {
        return None;
    }
    let text = std::str::from_utf8(&result.stdout).ok()?;
    let open = text
        .lines()
        .filter_map(|line| line.strip_prefix('f')?.parse::<u32>().ok())
        .count();
    let sockets = text
        .lines()
        .filter(|line| matches!(*line, "tIPv4" | "tIPv6"))
        .count();
    let states = text.lines().filter(|line| line.starts_with("TST=")).count();
    let listeners = text.lines().filter(|line| *line == "TST=LISTEN").count();
    (open > 0 && sockets == states).then(|| Descriptors {
        open: open as u64,
        connections: (sockets - listeners) as u64,
        listeners: listeners as u64,
    })
}

#[cfg(target_os = "linux")]
fn descriptors(pid: u32) -> Option<Descriptors> {
    use std::{collections::BTreeSet, fs};
    let dir = std::path::PathBuf::from(format!("/proc/{pid}"));
    let mut sockets = BTreeSet::new();
    let mut result = Descriptors {
        open: 0,
        connections: 0,
        listeners: 0,
    };
    for entry in fs::read_dir(dir.join("fd")).ok()? {
        let path = fs::read_link(entry.ok()?.path()).ok()?;
        result.open += 1;
        if let Some(inode) = path.to_str()?.strip_prefix("socket:[") {
            sockets.insert(inode.strip_suffix(']')?.to_owned());
        }
    }
    for table in ["net/tcp", "net/tcp6"] {
        for line in fs::read_to_string(dir.join(table)).ok()?.lines().skip(1) {
            let mut fields = line.split_ascii_whitespace();
            let state = fields.nth(3)?;
            if sockets.contains(fields.nth(5)?) {
                if state == "0A" {
                    result.listeners += 1;
                } else {
                    result.connections += 1;
                }
            }
        }
    }
    (result.open > 0).then_some(result)
}

#[derive(Clone, Copy)]
struct Heap {
    requested: u64,
    overhead: u64,
}

impl Heap {
    fn parse(text: &str, pid: u32) -> Option<Self> {
        let mut fields = text.split_ascii_whitespace();
        if fields.next()? != "SCM1" || fields.next()?.parse::<u32>().ok()? != pid {
            return None;
        }
        let requested = fields.next()?.parse::<u64>().ok()?;
        let overhead = fields.next()?.parse::<u64>().ok()?;
        requested.checked_add(overhead)?;
        (requested != 0 && overhead != 0 && fields.next().is_none()).then_some(Self {
            requested,
            overhead,
        })
    }

    fn total(self) -> u64 {
        self.requested + self.overhead
    }
}

// An optional trusted, read-only profiler adapter must attribute overhead
// separately and echo the sampled PID. Never retain a heap dump or its logs.
fn profile(path: &Path, pid: u32) -> Option<Heap> {
    let mut child = Command::new(path)
        .arg(pid.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => break,
            Ok(Some(_)) => return None,
            Ok(None) if Instant::now() < deadline => thread::sleep(Duration::from_millis(5)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
    let mut text = String::new();
    child.stdout?.take(129).read_to_string(&mut text).ok()?;
    if text.len() > 128 {
        return None;
    }
    Heap::parse(&text, pid)
}

pub(super) struct Snapshot {
    pub stats: Json,
    pub rss: Option<u64>,
    heap: Option<Heap>,
    descriptors: Option<Descriptors>,
    pub missing: Vec<&'static str>,
}

impl Snapshot {
    #[cfg(test)]
    pub(super) fn for_test(peak_rss: u64, cpu_us: u64) -> Self {
        Self {
            stats: object([
                ("peak_rss_bytes", Json::uint(peak_rss)),
                ("cpu_us", Json::uint(cpu_us)),
            ]),
            rss: Some(peak_rss),
            heap: None,
            descriptors: None,
            missing: Vec::new(),
        }
    }

    pub fn capture(owner: &Process, probe: Option<&Path>) -> Result<Self, Error> {
        let stats = Json::parse(&owner.request("sample")?)?;
        let pid = owner.pid();
        let rss = field(&stats, "rss_bytes")?.as_u64().filter(|&n| n > 0);
        let descriptors = descriptors(pid);
        let heap = probe.and_then(|path| profile(path, pid));
        let mut missing = Vec::new();
        if rss.is_none() {
            missing.push("rss_unavailable");
        }
        if descriptors.is_none() {
            missing.push("descriptor_or_tcp_counters_unavailable");
        }
        if let Some(fds) = descriptors {
            let offers = u64::from(number(&stats, "share_bytes")? > 0);
            check(
                fds.listeners == offers && fds.connections == 0,
                "unexpected idle listener or connection",
            )?;
        }
        if heap.is_none() {
            missing.push(if probe.is_some() {
                "heap_probe_failed_or_incomplete"
            } else {
                "no_live_heap_profiler"
            });
        }
        for key in ["tasks", "cpu_us", "peak_rss_bytes"] {
            number(&stats, key)?;
        }
        Ok(Self {
            stats,
            rss,
            heap,
            descriptors,
            missing,
        })
    }

    pub fn complete(&self) -> bool {
        self.missing.is_empty()
    }

    pub fn json(&self) -> Json {
        object([
            ("owner", self.stats.clone()),
            ("rss_bytes", Json::opt_uint(self.rss)),
            (
                "live_requested_bytes",
                Json::opt_uint(self.heap.map(|h| h.requested)),
            ),
            (
                "allocator_overhead_bytes",
                Json::opt_uint(self.heap.map(|h| h.overhead)),
            ),
            ("live_bytes", Json::opt_uint(self.heap.map(Heap::total))),
            (
                "open_descriptors",
                Json::opt_uint(self.descriptors.map(|d| d.open)),
            ),
            (
                "tcp_connections",
                Json::opt_uint(self.descriptors.map(|d| d.connections)),
            ),
            (
                "tcp_listeners",
                Json::opt_uint(self.descriptors.map(|d| d.listeners)),
            ),
            (
                "unavailable",
                Json::Array(self.missing.iter().copied().map(Json::string).collect()),
            ),
        ])
    }

    pub fn check_idle(&self, empty: &Self, count: u32) -> Result<(), Error> {
        drained(&self.stats, count)?;
        for key in ["tasks", "share_bytes", "share_metadata_bytes"] {
            check(
                number(&self.stats, key)? == number(&empty.stats, key)?,
                "dedicated idle resources or changed share",
            )?;
        }
        if let (Some(a), Some(b)) = (empty.descriptors, self.descriptors) {
            check(
                a == b && b.connections == 0,
                "idle descriptor or connection leak",
            )?;
        }
        Ok(())
    }
}

pub(super) struct Growth {
    pub live: Option<u64>,
    pub resident: Option<u64>,
    pub startup: u64,
    pub count: u32,
}

impl Growth {
    pub fn new(
        arm: Arm,
        count: u32,
        bare: &Snapshot,
        empty: &Snapshot,
        idle: &Snapshot,
    ) -> Result<Self, Error> {
        let base = reader(&empty.stats)?;
        let startup = if arm == Arm::Catalog {
            number(base, "catalog_bytes")? + number(base, "bookkeeping_bytes")?
        } else {
            0
        };
        let raw = number(reader(&idle.stats)?, "raw_bytes")?;
        // Include measured startup allocator overhead, charging at least the
        // reserved capacity. Subtract only distinct raw bytes, never claims.
        let live = (|| {
            let before = bare.heap?.total();
            let empty = empty.heap?.total();
            let charge = startup.max(empty.saturating_sub(before));
            idle.heap?
                .total()
                .checked_add(charge)?
                .checked_sub(empty)?
                .checked_sub(raw)
        })();
        let resident = (|| idle.rss?.checked_sub(empty.rss?.min(bare.rss?)))();
        Ok(Self {
            live,
            resident,
            startup,
            count,
        })
    }

    pub fn json(&self) -> Json {
        let n = u64::from(self.count);
        let metric = |bytes: Option<u64>, limit: u64| {
            let per = bytes.filter(|_| n > 0).map(|v| v.div_ceil(n));
            object([
                ("increment_bytes", Json::opt_uint(bytes)),
                ("bytes_per_binding_ceiling", Json::opt_uint(per)),
                ("limit_bytes", Json::uint(limit)),
                (
                    "within_limit",
                    if n == 10_000 {
                        per.map_or(Json::Null, |v| Json::Bool(v <= limit))
                    } else {
                        Json::Null
                    },
                ),
                (
                    "reason",
                    if n == 0 {
                        Json::string("empty_population")
                    } else if bytes.is_none() {
                        Json::string("counter_missing_or_negative_delta")
                    } else {
                        Json::Null
                    },
                ),
            ])
        };
        object([
            ("bindings", Json::uint(n)),
            ("startup_capacity_bytes", Json::uint(self.startup)),
            ("live_excluding_raw", metric(self.live, LIVE)),
            ("resident_including_raw", metric(self.resident, RESIDENT)),
        ])
    }
}

/// A conservative sum of high-water marks includes fixture generation,
/// the driver and both owners, even if their peaks were not simultaneous.
pub(super) fn peak(account: &Account) -> Result<u64, Error> {
    let mut sum = measure::peak_rss_bytes()?.ok_or("missing driver RSS guard")?;
    for owner in std::iter::once(&account.reader).chain(account.share.iter()) {
        let bytes = number(&owner.stats()?, "peak_rss_bytes")?;
        check(bytes > 0, "missing owner RSS guard")?;
        sum = sum.checked_add(bytes).ok_or("RSS counter overflow")?;
    }
    Ok(sum)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_capacity_and_allocator_overhead_are_charged_only_raw_content_is_excluded() {
        let sample = |measurement: &str, rss, raw| Snapshot {
            stats: object([(
                "reader",
                object([
                    ("catalog_bytes", Json::uint(120)),
                    ("bookkeeping_bytes", Json::uint(80)),
                    ("raw_bytes", Json::uint(raw)),
                ]),
            )]),
            rss: Some(rss),
            heap: Heap::parse(measurement, 71),
            descriptors: None,
            missing: Vec::new(),
        };
        let bare = sample("SCM1 71 900 100", 3000, 0);
        let empty = sample("SCM1 71 950 150", 3100, 0);
        let idle = sample("SCM1 71 1800 300", 5500, 400);
        let growth = Growth::new(Arm::Catalog, 2, &bare, &empty, &idle).unwrap();
        assert_eq!(growth.live, Some(800));
        assert_eq!(growth.resident, Some(2500));
        let larger = sample("SCM1 71 1120 180", 3400, 0);
        let growth = Growth::new(Arm::Catalog, 2, &bare, &larger, &idle).unwrap();
        assert_eq!(growth.live, Some(700));
        for bad in [
            "SCM1 17 1800 300",
            "SCM1 71 1800",
            "SCM1 71 1800 0",
            "SCM1 71 1800 300 extra",
        ] {
            let idle = sample(bad, 5500, 400);
            assert!(
                Growth::new(Arm::Catalog, 2, &bare, &empty, &idle)
                    .unwrap()
                    .live
                    .is_none()
            );
        }
    }
}
