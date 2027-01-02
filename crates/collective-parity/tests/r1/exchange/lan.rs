//! Supervised #234 only. The directories are independent. The reader
//! releases first; the Mac releases its signed readiness only after bind.
//! Neither release replaces the two live proofs on the TLS connection.

mod approval;
mod network;
#[cfg(test)]
mod tests;

use std::io::{self, IsTerminal};
use std::os::fd::AsFd;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use collective_runtime::DurationNs;
use collective_transport::TransportError::{Cancelled, Rejected};
use nix::sys::select::{FdSet, select};
use nix::sys::time::TimeVal;

use super::super::{bounded_for, edge};
use super::{Dialer, Fingerprint, Prepared, Result, Role, Run, now, publish, read, tls, wait_for};
use approval::{Grant, Introduction, Plan, Release, absent};
use network::{Direct, Network, Route, Traffic};

struct Local {
    role: Role,
    revision: &'static str,
    build: Fingerprint,
    network: Arc<dyn Network>,
}

pub async fn run(command: &str, dir: &Path, build: Fingerprint) -> Result<()> {
    let local = Local {
        role: if cfg!(target_os = "macos") {
            Role::Responder
        } else {
            Role::Reader
        },
        revision: env!("R1_REVISION"),
        build,
        network: Arc::new(Direct),
    };
    if command == "lan-preflight" {
        preflight(dir, &local)?;
        println!("R1 LAN preflight passed; offline only");
        return Ok(());
    }
    if !matches!(
        (command, local.role),
        ("lan-responder", Role::Responder) | ("lan-reader", Role::Reader)
    ) || !io::stdin().is_terminal()
        || !io::stderr().is_terminal()
    {
        return Err(Rejected);
    }
    let (plan, ..) = Plan::load(dir, &local)?;
    let mut run = Run::new(local.role);
    let traffic = Traffic::default();
    let outcome = bounded_for(dir, plan.remaining()?, async {
        let pending = prepare(&run, dir, &local, &plan)?;
        println!(
            "role={} prepared; waiting offline for LAN preflight",
            local.role.name()
        );
        wait_for(dir, "lan-checked").await?;
        let grant = Grant::checked(dir, &local)?;
        let delay = Duration::from_secs(grant.plan.start_utc).saturating_sub(now()?);
        tokio::time::sleep(delay).await;
        grant.plan.live()?;
        confirm(local.role).await?;
        let gate = Gate::release(dir, local, &pending, grant, traffic.clone())?;
        exchange(&mut run, pending, gate).await
    })
    .await;
    traffic.report(run.role);
    run.finish(outcome)
}

fn preflight(dir: &Path, local: &Local) -> Result<()> {
    absent(dir, "lan-used")?;
    absent(dir, "lan-ready")?;
    let grant = Grant::load(dir, local)?;
    publish(dir, "lan-checked", &(grant.id, grant.interface))
}

struct Pending {
    identity: Prepared,
    server: Option<tls::Server>,
}

fn prepare(run: &Run, dir: &Path, local: &Local, plan: &Plan) -> Result<Pending> {
    for file in [
        "lan-approval",
        "lan-checked",
        "lan-go",
        "lan-ready",
        "lan-used",
    ] {
        absent(dir, file)?;
    }
    let responder = match local.role {
        Role::Responder => None,
        Role::Reader => Some(Introduction::load(dir, plan, None)?.0),
    };
    let identity = run.identity(
        local.build,
        responder.as_ref().map(|s| &s.identity),
        DurationNs::saturating_from_std(plan.remaining()?),
    )?;
    let mut intro = Introduction {
        identity: identity.own.clone(),
        root: Vec::new(),
        adapter: Vec::new(),
        signature: Vec::new(),
    };
    let (file, server) = match local.role {
        Role::Responder => {
            let (root, server) = run.issue(plan.descriptor(), plan.period())?;
            intro.root = root;
            intro.adapter = server
                .endpoint
                .adapter_id
                .as_ref()
                .ok_or(Rejected)?
                .to_vec();
            ("lan-responder", Some(server))
        }
        Role::Reader => ("lan-reader", None),
    };
    intro.signature = (identity.sign)(&intro.statement(plan, responder.as_ref())?).to_vec();
    publish(dir, file, &intro)?;
    Ok(Pending { identity, server })
}

/// Only read a ready terminal. A blocking stdin task would outlive Ctrl-C,
/// withdrawal or the end of the window while waiting for an operator.
async fn confirm(role: Role) -> Result<()> {
    let mut nonce = [0; 4];
    SystemRandom::new().fill(&mut nonce).map_err(|_| Rejected)?;
    let phrase = format!(
        "RELEASE #234 {} {:08x}",
        role.name(),
        u32::from_be_bytes(nonce)
    );
    eprintln!("Direct LAN exposes both addresses. To release one attempt now, type: {phrase}");
    let input = io::stdin();
    loop {
        let mut fds = FdSet::new();
        fds.insert(input.as_fd());
        let mut zero = TimeVal::new(0, 0);
        if select(None, &mut fds, None, None, &mut zero).map_err(|_| Cancelled)? != 0 {
            let mut buf = [0; 64];
            let n = nix::unistd::read(&input, &mut buf).map_err(|_| Cancelled)?;
            return (&buf[..n] == format!("{phrase}\n").as_bytes())
                .then_some(())
                .ok_or(Cancelled);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

struct Gate {
    dir: PathBuf,
    local: Local,
    grant: Grant,
    release: Release,
    last_utc: Mutex<Duration>,
    traffic: Traffic,
}

impl Gate {
    fn release(
        dir: &Path,
        local: Local,
        pending: &Pending,
        grant: Grant,
        traffic: Traffic,
    ) -> Result<Arc<Self>> {
        absent(dir, "lan-used")?;
        absent(dir, "lan-ready")?;
        if grant.identity(local.role) != &pending.identity.own
            || Grant::checked(dir, &local)?.id != grant.id
        {
            return Err(Rejected);
        }
        let release = Release::sign(&grant, local.role, &pending.identity.sign)?;
        let last_utc = Mutex::new(grant.plan.live()?);
        if local.role == Role::Reader {
            publish(dir, "lan-go", &release)?;
            println!("Reader released; hand off lan-go and wait offline for lan-ready");
        }
        Ok(Arc::new(Self {
            dir: dir.to_owned(),
            local,
            grant,
            release,
            last_utc,
            traffic,
        }))
    }

    fn current(&self) -> Result<()> {
        self.grant.unchanged(&self.dir)?;
        let mut previous = self.last_utc.lock().unwrap();
        let time = self.grant.plan.live()?;
        if time < *previous {
            return Err(Cancelled);
        }
        *previous = time;
        Ok(())
    }

    async fn withdrawn(&self) -> Result<()> {
        loop {
            self.current()?;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    fn recheck(&self) -> Result<()> {
        let interface = self
            .local
            .network
            .interface(&self.grant.plan, self.local.role)?;
        if interface != self.grant.interface {
            return Err(Rejected);
        }
        self.release.verify(&self.grant, self.local.role)?;
        read::<Release>(&self.dir, "lan-go")?.verify(&self.grant, Role::Reader)?;
        if self.local.role == Role::Reader {
            read::<Release>(&self.dir, "lan-ready")?.verify(&self.grant, Role::Responder)?;
        }
        self.current()
    }
}

async fn exchange(run: &mut Run, pending: Pending, gate: Arc<Gate>) -> Result<()> {
    let work = async {
        let Pending {
            identity: Prepared { reader, sign, .. },
            server,
        } = pending;
        let ready = if reader.is_some() {
            "lan-ready"
        } else {
            "lan-go"
        };
        wait_for(&gate.dir, ready).await?;
        gate.recheck()?;
        let grant = &gate.grant;
        let selected = run.select(
            &grant.responder.identity,
            &grant.reader.identity,
            grant.plan.period(),
            grant.endpoint(),
            Some(grant.id),
        )?;
        match (reader, server) {
            (Some((_owner, window)), None) => {
                run.call(
                    selected,
                    grant.responder.root.clone(),
                    sign,
                    &window,
                    Dialer::with_tcp(gate.clone()),
                    || gate.current(),
                )
                .await
            }
            (None, Some(tls)) => {
                let server = selected.server(tls, sign)?;
                let (stream, start) = server.listener.validity().guard(gate.accept(run)).await?;
                run.serve(server, stream, start, || gate.current()).await
            }
            _ => Err(Rejected),
        }
    };
    tokio::select! {
        biased;
        stopped = gate.withdrawn() => stopped,
        outcome = work => { gate.current()?; outcome }
    }
}
