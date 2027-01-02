//! The only non-loopback socket boundary. Bind the verified interface and
//! exact local address, forbid gateway routing, then check both TCP ends.

use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};

use collective_runtime::{BoxFuture, CancellationToken, Clock, InstantNs};
use collective_transport::{
    AsyncRead, AsyncWrite, BoxAsyncStream, ContactEndpoint, TransportError, box_async_stream,
};
use nix::ifaddrs::getifaddrs;
use nix::net::if_::{InterfaceFlags, if_nametoindex};
use nix::sys::socket::{setsockopt, sockopt::DontRoute};
use socket2::SockRef;
use tokio::net::{TcpSocket, TcpStream};
use tokio_util::compat::TokioAsyncReadCompatExt;

use super::super::{Evidence, Result, Role, Run, publish};
use super::{Gate, Plan, absent, edge};
use TransportError::{Cancelled, Rejected, Unreachable};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) struct Route {
    pub responder: SocketAddrV4,
    pub reader: Ipv4Addr,
}

impl Route {
    fn addresses(&self, stream: &TcpStream, role: Role) -> Result<()> {
        let local = stream.local_addr().map_err(|_| Rejected)?;
        let remote = stream.peer_addr().map_err(|_| Rejected)?;
        let (server, client) = match role {
            Role::Responder => (local, remote),
            Role::Reader => (remote, local),
        };
        if server != SocketAddr::V4(self.responder)
            || client.ip() != IpAddr::V4(self.reader)
            || client.port() == 0
        {
            return Err(Rejected);
        }
        Ok(())
    }
}

pub(super) struct Bound {
    pub socket: TcpSocket,
    pub route: Route,
}

pub(super) trait Network: Send + Sync {
    fn interface(&self, plan: &Plan, role: Role) -> Result<NonZeroU32>;
    fn bind(&self, route: Route, role: Role, interface: NonZeroU32) -> Result<Bound>;
}

pub(super) struct Direct;

impl Network for Direct {
    fn interface(&self, plan: &Plan, role: Role) -> Result<NonZeroU32> {
        let host = plan.host(role);
        let mut found = false;
        for item in getifaddrs().map_err(|_| Rejected)? {
            let Some(address) = item.address.as_ref().and_then(|a| a.as_sockaddr_in()) else {
                continue;
            };
            if address.ip() == host.ip {
                let mask = item
                    .netmask
                    .as_ref()
                    .and_then(|a| a.as_sockaddr_in())
                    .ok_or(Rejected)?;
                if found
                    || item.interface_name != host.interface
                    || mask.ip() != plan.mask()
                    || !item.flags.contains(
                        InterfaceFlags::IFF_UP
                            | InterfaceFlags::IFF_RUNNING
                            | InterfaceFlags::IFF_BROADCAST,
                    )
                    || item
                        .flags
                        .intersects(InterfaceFlags::IFF_LOOPBACK | InterfaceFlags::IFF_POINTOPOINT)
                {
                    return Err(Rejected);
                }
                found = true;
            } else if address.ip() == plan.path().reader
                || address.ip() == *plan.path().responder.ip()
            {
                // The other participant must not be another local address.
                return Err(Rejected);
            }
        }
        if !found {
            return Err(Rejected);
        }
        NonZeroU32::new(if_nametoindex(host.interface.as_str()).map_err(|_| Rejected)?)
            .ok_or(Rejected)
    }

    fn bind(&self, route: Route, role: Role, interface: NonZeroU32) -> Result<Bound> {
        let socket = TcpSocket::new_v4().map_err(|_| Unreachable)?;
        let options = SockRef::from(&socket);
        options
            .bind_device_by_index_v4(Some(interface))
            .map_err(|_| Rejected)?;
        if options.device_index_v4().map_err(|_| Rejected)? != Some(interface) {
            return Err(Rejected);
        }
        setsockopt(&socket, DontRoute, &true).map_err(|_| Rejected)?;
        let local = match role {
            Role::Responder => route.responder,
            Role::Reader => SocketAddrV4::new(route.reader, 0),
        };
        socket.bind(local.into()).map_err(|_| Unreachable)?;
        Ok(Bound { socket, route })
    }
}

impl Gate {
    fn bind(&self, role: Role) -> Result<Bound> {
        if self.local.role != role {
            return Err(Rejected);
        }
        if role == Role::Responder {
            absent(&self.dir, "lan-ready")?;
        }
        self.recheck()?;
        // Consume before the first socket, including a failed bind. Neither
        // a second task nor a late restart gets another attempt.
        publish(&self.dir, "lan-used", &self.grant.id)?;
        self.current()?;
        self.local
            .network
            .bind(self.grant.plan.path(), role, self.grant.interface)
    }

    pub(super) async fn accept(
        self: &Arc<Self>,
        run: &mut Run,
    ) -> Result<(BoxAsyncStream, InstantNs)> {
        let Bound { socket, route } = self.bind(Role::Responder)?;
        self.recheck()?;
        let listener = Arc::new(socket.listen(1).map_err(|_| Unreachable)?);
        run.track_listener(&listener);
        if listener.local_addr().map_err(|_| Rejected)? != SocketAddr::V4(route.responder) {
            return Err(Rejected);
        }
        publish(&self.dir, "lan-ready", &self.release)?;
        println!("Responder listening once; hand off lan-ready");
        let (tcp, _) = listener.accept().await.map_err(|_| Unreachable)?;
        let start = run.clock.now();
        drop(listener);
        run.evidence.counts.lock().unwrap().accepts += 1;
        Ok((self.wrap(tcp, route)?, start))
    }

    fn wrap(self: &Arc<Self>, tcp: TcpStream, route: Route) -> Result<BoxAsyncStream> {
        route.addresses(&tcp, self.local.role)?;
        self.recheck()?;
        Ok(box_async_stream(Wire {
            io: box_async_stream(tcp.compat()),
            gate: self.clone(),
        }))
    }
}

impl edge::OpenTcp for Arc<Gate> {
    fn open<'a>(
        &'a self,
        endpoint: &'a ContactEndpoint,
        cancel: CancellationToken,
        evidence: &'a Evidence,
    ) -> BoxFuture<'a, Result<BoxAsyncStream>> {
        Box::pin(async move {
            if endpoint != &self.grant.endpoint() {
                return Err(Rejected);
            }
            if cancel.is_cancelled() {
                return Err(Cancelled);
            }
            let Bound { socket, route } = self.bind(Role::Reader)?;
            self.recheck()?;
            let tcp = tokio::select! {
                biased;
                () = cancel.cancelled() => return Err(Cancelled),
                result = async {
                    evidence.counts.lock().unwrap().dials += 1;
                    socket.connect(route.responder.into()).await
                } => result.map_err(|_| Unreachable)?,
            };
            self.wrap(tcp, route)
        })
    }
}

#[derive(Default)]
pub(super) struct Totals {
    pub sent: usize,
    pub received: usize,
    pub exceeded: bool,
}

#[derive(Default, Clone)]
pub(super) struct Traffic(pub Arc<Mutex<Totals>>);

impl Traffic {
    pub fn report(&self, role: Role) {
        let totals = self.0.lock().unwrap();
        println!(
            "role={} tcp_sent={} tcp_received={} tcp_bytes={} budget_exceeded={}",
            role.name(),
            totals.sent,
            totals.received,
            totals.sent + totals.received,
            totals.exceeded
        );
    }
}

// Below rustls, including handshake, proofs, HTTP and close alerts. Split
// the cap by direction so simultaneous writes cannot spend the same bytes.
struct Wire {
    io: BoxAsyncStream,
    gate: Arc<Gate>,
}

impl Wire {
    fn allowed(&self, writing: bool, length: usize) -> io::Result<usize> {
        self.gate
            .current()
            .map_err(|_| io::ErrorKind::ConnectionAborted)?;
        let mut totals = self.gate.traffic.0.lock().unwrap();
        let used = if writing {
            totals.sent
        } else {
            totals.received
        };
        let left = self.gate.grant.plan.max_tcp_bytes / 2 - used;
        if totals.exceeded || (left == 0 && length != 0) || (writing && length > left) {
            totals.exceeded = true;
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(length.min(left))
    }
}

impl AsyncRead for Wire {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let limit = self.allowed(false, buf.len())?;
        let n = ready!(self.io.as_mut().poll_read(cx, &mut buf[..limit]))?;
        self.gate.traffic.0.lock().unwrap().received += n;
        Poll::Ready(Ok(n))
    }
}

impl AsyncWrite for Wire {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.allowed(true, buf.len())?;
        let n = ready!(self.io.as_mut().poll_write(cx, buf))?;
        self.gate.traffic.0.lock().unwrap().sent += n;
        Poll::Ready(Ok(n))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.allowed(true, 0)?;
        self.io.as_mut().poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.allowed(true, 0)?;
        self.io.as_mut().poll_close(cx)
    }
}
