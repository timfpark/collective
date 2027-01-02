//! Sample the child, not the workload generator. RSS is not an allocation
//! counter, and neither is the catalog's admission charge.

use super::process::Host;
use super::*;
use crate::filesystem::corpus::gate::observations::field;

struct Os {
    rss: Option<u64>,
    allocated: Option<u64>,
    files: Option<(u64, u64, u64)>,
}

#[cfg(target_os = "macos")]
fn inspect(pid: u32, raw: &Json) -> Result<Os> {
    use std::process::Command;
    let files = process::Running::launch(Command::new("/usr/sbin/lsof").args([
        "-nP",
        "-p",
        &pid.to_string(),
        "-FftT",
    ]))
    .and_then(|mut child| child.wait(0))
    .ok()
    .and_then(|result| {
        let s = result.stdout;
        if !s.lines().any(|l| l == "tunix") {
            return None;
        }
        let handles = s
            .lines()
            .filter(|l| {
                l.strip_prefix('f')
                    .is_some_and(|f| f.parse::<u32>().is_ok())
            })
            .count();
        let sockets = s
            .lines()
            .filter(|l| matches!(*l, "tIPv4" | "tIPv6"))
            .count();
        let listeners = s.lines().filter(|l| *l == "TST=LISTEN").count();
        (handles > 0).then_some((handles as u64, sockets as u64, listeners as u64))
    });
    Ok(Os {
        rss: field(raw, "resident_bytes")?.as_u64().filter(|&v| v > 0),
        allocated: field(raw, "live_bytes")?.as_u64().filter(|&v| v > 0),
        files,
    })
}

#[cfg(target_os = "linux")]
fn inspect(pid: u32, _: &Json) -> Result<Os> {
    let root = PathBuf::from(format!("/proc/{pid}"));
    let rss = fs::read_to_string(root.join("status"))
        .ok()
        .and_then(|s| {
            s.lines()
                .find_map(|s| s.strip_prefix("VmRSS:"))?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()?
                .checked_mul(1024)
        })
        .filter(|n| *n > 0);
    let files = || {
        let mut sockets = BTreeSet::new();
        let mut handles = 0;
        for fd in fs::read_dir(root.join("fd")).ok()? {
            let target = fs::read_link(fd.ok()?.path()).ok()?;
            handles += 1;
            if let Some(inode) = target
                .to_string_lossy()
                .strip_prefix("socket:[")
                .and_then(|s| s.strip_suffix(']'))
            {
                sockets.insert(inode.to_string());
            }
        }
        let mut network = 0;
        let mut listeners = 0;
        for table in ["net/tcp", "net/tcp6"] {
            for row in fs::read_to_string(root.join(table)).ok()?.lines().skip(1) {
                let columns: Vec<_> = row.split_whitespace().collect();
                if sockets.contains(*columns.get(9)?) {
                    network += 1;
                    listeners += u64::from(columns[3] == "0A");
                }
            }
        }
        Some((handles, network, listeners))
    };
    Ok(Os {
        rss,
        files: files(),
        allocated: None,
    })
}

pub(super) struct Sample {
    os: Os,
    raw: Json,
    pub stored: u64,
    pub metadata: u64,
    target: u64,
    cache: u64,
    cpu: Option<u64>,
    peak: Option<u64>,
}

fn cost(details: &str, prefix: &str) -> Result<u64> {
    let rest = details.split_once(prefix).ok_or("missing status cost")?.1;
    Ok(rest
        .split_once(" B")
        .ok_or("missing status units")?
        .0
        .parse()?)
}

impl Sample {
    pub fn take(
        host: &Host,
        expected: &[(usize, &Tree)],
        reader: Option<&Tree>,
        stalled: bool,
        decision: &mut Decision,
    ) -> Result<Self> {
        let (output, raw) = host.status()?;
        let os = inspect(host.pid(), &raw)?;
        let details = &output.stderr;
        let status = &output.stdout;
        let n = expected.len();
        check(
            status.starts_with("Owner: Foreground host")
                && status.contains("Donated: 0 B")
                && status.contains("Offline copies: none | Announcing: no")
                && details.contains(&format!(
                    "Share slots: {n}/4 occupied ({n} active, 0 pending, 0 draining)"
                ))
                && details.contains(&format!(
                    "Reader slots: {}/8 occupied",
                    usize::from(reader.is_some())
                )),
            "changed or missing role",
        )?;
        for &(slot, tree) in expected {
            let name = NAMES[slot];
            check(
                status.contains(&format!("Snapshot: {name} at {}", tree.root))
                    && details.contains(&format!("| {name}: {} B encoded", tree.bytes())),
                "wrong live grant",
            )?;
        }
        let cache = cost(details, "Cache: ")?;
        if let Some(music) = reader {
            check(
                status.contains(&format!("Joined music at {}", music.root))
                    && cache == music.bytes(),
                "lost reader or cache",
            )?;
        } else {
            check(cache == 0, "unclaimed reader data")?;
        }
        let stored = cost(details, "Serving store: ")?;
        let metadata = cost(details, "Catalog: ")?;
        let target = expected
            .iter()
            .map(|(_, tree)| report::BASE + report::PER_CID * tree.objects.len() as u64)
            .sum();
        let connections = number(&raw, "connections")?;
        let reads = number(&raw, "reads")?;
        check(
            stored <= STORE
                && metadata <= CATALOG
                && (n == 0) == (metadata == 0)
                && number(&raw, "peak_connections")? <= CONNECTIONS as u64
                && number(&raw, "peak_reads")? <= READS as u64,
            "live budget breach",
        )?;
        check(
            (reads, connections) == if stalled { (2, 3) } else { (0, 0) },
            &format!("unexpected pending work: {reads} deliveries, {connections} connections"),
        )?;
        if let Some((_, sockets, listening)) = os.files {
            check(
                listening == n as u64 && sockets == listening + connections,
                &format!(
                    "OS observed {sockets} sockets and {listening} listeners; expected {connections} sessions and {n} listeners"
                ),
            )?;
        } else {
            decision
                .missing
                .insert("OS handle/listener inspection unavailable");
        }
        if os.rss.is_none() {
            decision.missing.insert("current RSS unavailable");
        }
        if os.allocated.is_none() {
            decision
                .missing
                .insert("live allocation size unavailable: requires macOS malloc zone statistics");
        }
        let cpu = field(&raw, "cpu_us")?.as_u64();
        let peak = field(&raw, "peak_rss_bytes")?.as_u64().filter(|v| *v != 0);
        if cpu.is_none() || peak.is_none() {
            decision
                .missing
                .insert("getrusage CPU or peak RSS unavailable");
        }
        if field(&raw, "debug_assertions")?.as_bool() != Some(false) {
            decision.missing.insert("CLI is not a release build");
        }
        Ok(Self {
            os,
            raw,
            stored,
            metadata,
            target,
            cache,
            cpu,
            peak,
        })
    }

    /// Positive control for the same meters used to establish idle silence.
    pub fn check_activity(&self, reader: bool) -> Result<()> {
        check(
            number(&self.raw, "accepts")? > 0
                && number(&self.raw, "tx_bytes")? > 0
                && number(&self.raw, "rx_bytes")? > 0
                && number(&self.raw, "server_polls")? > 0
                && number(&self.raw, "dials")? == if reader { 5 } else { 0 },
            "unobserved peer work or unexpected reader dial",
        )
    }

    pub fn idle(&self, before: &Self, empty: &Self, decision: &mut Decision) -> Result<Json> {
        let mut counters = BTreeMap::new();
        for name in ["accepts", "dials", "tx_bytes", "rx_bytes"] {
            let end = number(&self.raw, name)?;
            check(
                end == number(&before.raw, name)? && end == 0,
                "peer traffic before active window",
            )?;
            counters.insert(name.into(), Json::uint(end));
        }
        let polls = number(&self.raw, "server_polls")?
            .checked_sub(number(&before.raw, "server_polls")?)
            .ok_or("poll count regressed")?;
        check(polls == 0, "idle accept loop was polled")?;
        counters.insert("server_polls".into(), Json::uint(polls));
        let tasks = number(&self.raw, "tasks")?;
        check(
            tasks == number(&before.raw, "tasks")?
                && tasks == number(&empty.raw, "tasks")? + u64::from(self.stored > 0),
            "unexpected per-idle-grant work",
        )?;
        let cpu = self
            .cpu
            .zip(before.cpu)
            .map(|(b, a)| b.checked_sub(a).ok_or("CPU counter regressed"))
            .transpose()?;
        Ok(object([
            ("peer_activity", Json::Object(counters)),
            ("cpu_us", Json::opt_uint(cpu)),
            ("allocation", self.allocation_since(empty, decision)?),
        ]))
    }

    pub fn allocation_since(&self, base: &Self, decision: &mut Decision) -> Result<Json> {
        if self.target == 0 {
            return Ok(Json::Null);
        }
        let target = self
            .target
            .checked_sub(base.target)
            .ok_or("invalid offer target")?;
        let growth = self
            .stored
            .checked_sub(base.stored)
            .ok_or("unexpected loss of serving bytes")?;
        let extra = self
            .os
            .allocated
            .zip(base.os.allocated)
            .map(|(b, a)| i128::from(b) - i128::from(a) - i128::from(growth));
        if extra.is_some_and(|n| n > i128::from(target)) {
            decision.missed.insert("live_allocation_target");
        }
        Ok(object([
            (
                "incremental_allocated_beyond_store",
                match extra {
                    Some(bytes) => Json::Number(crate::json::JsonNumber::Int(bytes.try_into()?)),
                    None => Json::Null,
                },
            ),
            ("distinct_growth_bytes", Json::uint(growth)),
            ("target_bytes", Json::uint(target)),
            (
                "within_target",
                extra.map_or(Json::Null, |b| Json::Bool(b <= i128::from(target))),
            ),
        ]))
    }

    pub fn change(&self, after: &Self) -> Result<Json> {
        let diff = |a: Option<u64>, b: Option<u64>| match a.zip(b) {
            None => Ok(Json::Null),
            Some((a, b)) => report::delta(a, b),
        };
        Ok(object([
            ("rss_bytes", diff(self.os.rss, after.os.rss)?),
            (
                "allocated_bytes",
                diff(self.os.allocated, after.os.allocated)?,
            ),
            (
                "handles",
                diff(self.os.files.map(|v| v.0), after.os.files.map(|v| v.0))?,
            ),
            (
                "tasks",
                report::delta(number(&self.raw, "tasks")?, number(&after.raw, "tasks")?)?,
            ),
            ("store_bytes", report::delta(self.stored, after.stored)?),
            (
                "catalog_charge_bytes",
                report::delta(self.metadata, after.metadata)?,
            ),
        ]))
    }

    pub fn rss(&self) -> Option<u64> {
        self.os.rss
    }

    pub fn peak_growth(&self, empty: &Self) -> Result<Json> {
        match empty.peak.zip(self.peak) {
            Some((a, b)) => report::delta(a, b),
            None => Ok(Json::Null),
        }
    }

    pub fn json(&self) -> Json {
        object([
            ("rss_bytes", Json::opt_uint(self.os.rss)),
            ("allocated_bytes", Json::opt_uint(self.os.allocated)),
            ("handles", Json::opt_uint(self.os.files.map(|v| v.0))),
            ("tcp_sockets", Json::opt_uint(self.os.files.map(|v| v.1))),
            ("listeners", Json::opt_uint(self.os.files.map(|v| v.2))),
            ("owner_counters", self.raw.clone()),
            ("catalog_charge_bytes", Json::uint(self.metadata)),
            ("store_bytes", Json::uint(self.stored)),
            ("reader_cache_bytes", Json::uint(self.cache)),
        ])
    }
}

#[cfg(test)]
#[test]
fn idle_polling_is_a_veto_and_missing_allocations_cannot_clear_the_target() -> Result<()> {
    let sample = |polls, allocated| Sample {
        os: Os {
            allocated,
            rss: Some(100_000),
            files: None,
        },
        raw: object([
            ("server_polls", Json::uint(polls)),
            ("tasks", Json::uint(1)),
            ("dials", Json::uint(0)),
            ("accepts", Json::uint(0)),
            ("rx_bytes", Json::uint(0)),
            ("tx_bytes", Json::uint(0)),
        ]),
        stored: 0,
        metadata: 0,
        target: 0,
        cache: 0,
        cpu: None,
        peak: None,
    };
    let mut decision = Decision::default();
    let empty = sample(0, Some(1024));
    let mut current = sample(1, None);
    assert!(current.idle(&empty, &empty, &mut decision).is_err());
    current.stored = 100;
    current.target = report::BASE + report::PER_CID;
    let missing = current.allocation_since(&empty, &mut decision)?;
    assert_eq!(field(&missing, "within_target")?, &Json::Null);
    current.os.allocated = Some(1024 + 100 + current.target + 1);
    let over = current.allocation_since(&empty, &mut decision)?;
    assert_eq!(field(&over, "within_target")?, &Json::Bool(false));
    assert_eq!(decision.verdict(), "negative");
    Ok(())
}
