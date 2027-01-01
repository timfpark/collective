//! Non-shipping SCM-4 owner. Both arms use the same foreground runtime,
//! private trial socket, serving store and delivery boundary. Never discover
//! an account, accept an input directory or consult the preview registry.

mod access;

use std::cell::{Cell, OnceCell};
use std::env;
use std::io::{self, ErrorKind};
use std::os::unix::fs::DirBuilderExt;
use std::process::ExitCode;
use std::time::{Duration, Instant};

use collective_fs::draft::membership::{Catalog, Error as Fault, Limits};
use collective_object::Cid;
use futures_util::stream::{FuturesUnordered, StreamExt};
use nix::sys::resource::{UsageWho, getrusage};
use nix::sys::time::TimeValLike;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::runtime::{Builder, Handle};
use tokio::time::timeout;

use super::{Action, Owner, Readers, Role, Sessions};
use crate::control::{self, DEADLINE, MAX_BODY, MAX_EXCHANGES, Server};
use crate::link::safe_alias;
use crate::session::{Preview, STORE_BYTES};

fn invalid() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "invalid membership trial exchange")
}

fn cid(value: &str) -> io::Result<Cid> {
    Cid::from_text(value).map_err(|_| invalid())
}

pub(crate) fn run() -> io::Result<ExitCode> {
    if cfg!(debug_assertions) || super::tor_only() {
        return Err(io::Error::other("requires a direct, release trial build"));
    }
    let args: Vec<_> = env::args().skip(2).collect();
    let [mode, arm, metadata, raw, notices] = args.as_slice() else {
        return Err(invalid());
    };
    let owner = match mode.as_str() {
        "host" => Owner::Host,
        "standalone" => Owner::Standalone(Role::Reader),
        "share" => Owner::Standalone(Role::Share),
        _ => return Err(invalid()),
    };
    let limits = Limits {
        catalog_bytes: metadata.parse().map_err(|_| invalid())?,
        cache_bytes: raw.parse().map_err(|_| invalid())?,
        ..Limits::default()
    };
    if !matches!(arm.as_str(), "control" | "catalog")
        || ![Limits::default().catalog_bytes, 1 << 30].contains(&limits.catalog_bytes)
        || !(1..=STORE_BYTES as usize).contains(&limits.cache_bytes)
    {
        return Err(invalid());
    }
    let account = env::current_dir()?;
    control::directory(&account, false)?.ok_or_else(invalid)?;
    let dir = account.join(mode);
    std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
    Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let mut sessions = Sessions::new(owner, Preview, false).map_err(|_| invalid())?;
            if limits.cache_bytes as u64 != STORE_BYTES {
                sessions.readers = Readers::new(limits.cache_bytes as u64);
            }
            if owner != Owner::Standalone(Role::Reader) {
                sessions
                    .shares
                    .trial_notices(cid(notices)?)
                    .await
                    .map_err(|_| invalid())?;
            }
            let worker = Worker {
                sessions,
                prototype: arm == "catalog" && mode != "share",
                catalog: OnceCell::new(),
                limits,
                peak_output: Cell::new(0),
            };
            let server = Server::bind(&dir)?;
            let mut stop = worker.serve(&server).await?;
            // Dropping the exchange set cancels even clients stalled on delivery.
            if let Some(catalog) = worker.catalog.get() {
                let s = catalog.status();
                if s.reads + s.in_flight + s.leaving + s.cache.pins + s.work_bytes != 0 || s.joining
                {
                    return Err(invalid());
                }
            }
            drop(worker.catalog);
            worker.sessions.shutdown().await?;
            server.close()?;
            timeout(DEADLINE, send(&mut stop, "stopped")).await??;
            Ok(ExitCode::SUCCESS)
        })
}

struct Worker {
    sessions: Sessions<Preview>,
    prototype: bool,
    catalog: OnceCell<Box<Catalog>>,
    limits: Limits,
    peak_output: Cell<usize>,
}

async fn send(stream: &mut (impl AsyncWriteExt + Unpin), text: &str) -> io::Result<()> {
    if text.len() > MAX_BODY {
        return Err(invalid());
    }
    stream.write_u16(text.len() as u16).await?;
    stream.write_all(text.as_bytes()).await
}

async fn receive(stream: &mut UnixStream) -> io::Result<String> {
    let n = stream.read_u16().await? as usize;
    if n > MAX_BODY {
        return Err(invalid());
    }
    let mut bytes = vec![0; n];
    stream.read_exact(&mut bytes).await?;
    String::from_utf8(bytes).map_err(|_| invalid())
}

impl Worker {
    fn catalog(&self) -> Option<&Catalog> {
        self.catalog.get().map(Box::as_ref)
    }

    async fn serve(&self, server: &Server) -> io::Result<UnixStream> {
        let mut exchanges = FuturesUnordered::new();
        loop {
            tokio::select! {
                Some(result) = exchanges.next(), if !exchanges.is_empty() => match result {
                    Ok(Some(stop)) => return Ok(stop),
                    Ok(None) => {}
                    Err(e) => eprintln!("Trial exchange ended: {e}"),
                },
                result = server.trial_client() => {
                    let stream = result?;
                    if exchanges.len() < MAX_EXCHANGES {
                        exchanges.push(self.exchange(stream));
                    }
                }
            }
        }
    }

    async fn exchange(&self, mut stream: UnixStream) -> io::Result<Option<UnixStream>> {
        let request = timeout(DEADLINE, receive(&mut stream)).await??;
        let command = request.strip_prefix("SCM1 ").ok_or_else(invalid)?;
        let (verb, arg) = command.split_once(' ').unwrap_or((command, ""));
        if command == "stop" {
            return Ok(Some(stream));
        }
        if self.sessions.owner == Owner::Standalone(Role::Share)
            && !matches!(verb, "hello" | "stats" | "sample" | "status")
        {
            return Err(invalid());
        }
        if self.prototype
            && self.catalog().is_none()
            && !matches!(verb, "hello" | "stats" | "sample" | "init")
        {
            return Err(invalid());
        }
        match verb {
            "aliases" => timeout(Duration::from_secs(30), self.aliases(&mut stream, arg)).await??,
            "open" | "ls" => {
                let deadline = if verb == "open" {
                    Duration::from_secs(375)
                } else {
                    DEADLINE
                };
                timeout(deadline, self.read(&mut stream, verb, arg)).await??;
            }
            "join" | "prompt_join" => {
                let attached = self.sessions.owner == Owner::Host;
                if attached != (verb == "join") {
                    return Err(invalid());
                }
                timeout(DEADLINE, self.join(&mut stream, arg, attached)).await??;
            }
            _ => {
                timeout(DEADLINE, async {
                    let reply = self.local(verb, arg).await?;
                    send(&mut stream, &reply).await
                })
                .await??
            }
        }
        Ok(None)
    }

    async fn local(&self, verb: &str, arg: &str) -> io::Result<String> {
        let readers = &self.sessions.readers;
        match verb {
            "hello" => {
                let shares = self.sessions.shares.status().map_err(|_| invalid())?;
                let link = shares
                    .active
                    .first()
                    .map(|s| s.link.to_string())
                    .unwrap_or_else(|| "-".into());
                Ok(format!(
                    "SCM1 {} {} {} {} {} {link}",
                    std::process::id(),
                    self.sessions.owner.tag(),
                    self.prototype,
                    self.limits.catalog_bytes,
                    self.limits.cache_bytes
                ))
            }
            "init" => {
                if self.prototype {
                    self.catalog
                        .set(Box::new(Catalog::new(self.limits).map_err(|_| invalid())?))
                        .map_err(|_| invalid())?;
                }
                Ok("ready".into())
            }
            "status" => {
                let (joined, joining, leaving) = if let Some(c) = self.catalog() {
                    let s = c.status();
                    (s.joined, s.joining, s.leaving)
                } else {
                    let s = readers.status().await;
                    (s.joined.len(), s.joining, s.leaving as usize)
                };
                let shares = self.sessions.shares.status().map_err(|_| invalid())?;
                let offer = match shares.active.as_slice() {
                    [one] => one.link.root().to_text(),
                    [] => "-".into(),
                    _ => return Err(invalid()),
                };
                Ok(format!(
                    "status {} {joined} {joining} {leaving} {offer}",
                    self.sessions.owner.tag()
                ))
            }
            "stats" | "sample" => self.stats(verb == "sample").await,
            "detail" => {
                let d = self
                    .catalog()
                    .ok_or_else(invalid)?
                    .detail(arg)
                    .ok_or_else(invalid)?;
                Ok(format!(
                    "{} {} {} {} {} {}",
                    d.alias, d.root, d.generation, d.root_cached, d.cached_bytes, d.reads
                ))
            }
            "alias" | "root" => self.lookup(verb, arg),
            "rename" => {
                let (from, to) = arg.split_once(' ').ok_or_else(invalid)?;
                self.catalog()
                    .ok_or_else(invalid)?
                    .rename(from, to)
                    .map_err(|_| invalid())?;
                Ok("renamed".into())
            }
            "evict" => {
                for name in arg.split(' ') {
                    let id = cid(name)?;
                    if let Some(c) = self.catalog() {
                        if c.evict(&id) != Ok(true) {
                            return Err(invalid());
                        }
                    } else {
                        readers
                            .cache
                            .trial_evict(&id)
                            .await
                            .map_err(|_| invalid())?;
                    }
                }
                Ok("evicted".into())
            }
            "leave" => {
                if let Some(c) = self.catalog() {
                    c.leave(arg).await.map_err(|_| invalid())?;
                } else {
                    // Pause even the last standalone leave after drain, so the
                    // parent can sample released resources before process exit.
                    let action = Action::parse("leave", arg).ok_or_else(invalid)?;
                    let selected = readers.select(&action).map_err(|_| invalid())?;
                    readers
                        .leave(selected.slot, &selected.binding)
                        .await
                        .map_err(|_| invalid())?;
                }
                Ok("left".into())
            }
            _ => Err(invalid()),
        }
    }

    fn lookup(&self, verb: &str, arg: &str) -> io::Result<String> {
        let root = (verb == "root").then(|| cid(arg)).transpose()?;
        if let Some(c) = self.catalog() {
            let before = c.status();
            let start = Instant::now();
            let hit = match &root {
                Some(id) => c.by_root(id),
                None => c.detail(arg),
            };
            let ns = start.elapsed().as_nanos();
            let after = c.status();
            let comparisons = if root.is_some() {
                after.root_comparisons - before.root_comparisons
            } else {
                after.alias_comparisons - before.alias_comparisons
            };
            let answer = hit.map_or_else(|| "-".into(), |d| format!("{} {}", d.alias, d.root));
            return Ok(format!("{ns} {comparisons} {answer}"));
        }
        if root.is_some() || !safe_alias(arg) {
            return Err(invalid());
        }
        let action = Action::Leave(arg.into());
        let start = Instant::now();
        let selected = self.sessions.readers.select(&action);
        let ns = start.elapsed().as_nanos();
        let answer = match selected {
            Ok(s) => format!("{} {}", *s.binding.alias.borrow(), s.binding.reader.root),
            Err(control::Rejection::NotJoined) => "-".into(),
            Err(_) => return Err(invalid()),
        };
        Ok(format!("{ns} - {answer}"))
    }

    async fn aliases(&self, stream: &mut UnixStream, prefix: &str) -> io::Result<()> {
        let Some(c) = self.catalog() else {
            if !prefix.is_empty() {
                return Err(invalid());
            }
            let readers = self.sessions.readers.status().await;
            let names: String = readers
                .joined
                .iter()
                .map(|r| format!("{}\n", r.alias))
                .collect();
            return timeout(DEADLINE, send(stream, &format!("complete {names}"))).await?;
        };
        let mut pages = c
            .aliases((!prefix.is_empty()).then_some(prefix))
            .map_err(|_| invalid())?;
        loop {
            let body = match pages.next_page() {
                Ok(Some(names)) => format!("page {}\n", names.join("\n")),
                Ok(None) => return timeout(DEADLINE, send(stream, "end")).await?,
                Err(Fault::Changed) => {
                    return timeout(DEADLINE, send(stream, "incomplete")).await?;
                }
                Err(_) => return Err(invalid()),
            };
            timeout(DEADLINE, async {
                send(stream, &body).await?;
                if receive(stream).await? != "next" {
                    return Err(invalid());
                }
                Ok(())
            })
            .await??;
        }
    }

    async fn stats(&self, sample: bool) -> io::Result<String> {
        let rss = if sample {
            memory_stats::memory_stats().map(|s| s.physical_mem)
        } else {
            None
        };
        let u = getrusage(UsageWho::RUSAGE_SELF).map_err(io::Error::from)?;
        let shares = self.sessions.shares.status().map_err(|_| invalid())?;
        let mut stats = json!({
            "rss_bytes": rss,
            "cpu_us": u.user_time().num_microseconds() + u.system_time().num_microseconds(),
            "peak_rss_bytes": u.max_rss() as u64 * if cfg!(target_os = "macos") { 1 } else { 1024 },
            "tasks": Handle::current().metrics().num_alive_tasks(),
            "share_bytes": shares.stored, "share_metadata_bytes": shares.metadata,
            "peak_delivery_buffer_bytes": self.peak_output.get(),
        });
        if let Some(c) = self.catalog() {
            let s = c.status();
            stats["reader"] = json!({
                "joined": s.joined, "reads": s.reads, "joining": s.joining, "leaving": s.leaving,
                "work_bytes": s.work_bytes, "peak_work_bytes": s.peak_work_bytes,
                "catalog_bytes": s.catalog_bytes, "reserved_bytes": s.reserved_bytes,
                "peak_catalog_bytes": s.peak_catalog_bytes, "in_flight": s.in_flight,
                "objects": s.cache.objects, "pins": s.cache.pins, "claims": s.cache.claims,
                "raw_bytes": s.cache.raw_bytes, "bookkeeping_bytes": s.cache.bookkeeping_bytes,
                "peak_bookkeeping_bytes": s.cache.peak_bookkeeping_bytes, "hits": s.cache.hits,
                "evictions": s.cache.evictions, "bypasses": s.cache.bypasses,
                "peer_requests": s.peer_requests,
            });
        } else {
            let r = &self.sessions.readers;
            let s = r.status().await;
            let (objects, claims, pins, hits, evictions) = r.cache.trial_usage().await;
            stats["reader"] = json!({
                "joined": s.joined.len(), "reads": super::READS - r.reads.available_permits(),
                "joining": s.joining, "leaving": s.leaving, "raw_bytes": s.total,
                "objects": objects, "pins": pins, "claims": claims, "hits": hits, "evictions": evictions,
                "catalog_bytes": null, "bookkeeping_bytes": null, "work_bytes": null,
                "accounting_reason": "fixed_slots_do_not_meter_capacity",
            });
        }
        Ok(stats.to_string())
    }
}
