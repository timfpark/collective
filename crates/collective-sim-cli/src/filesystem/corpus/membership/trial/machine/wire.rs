//! An external caller and three loopback sources, not one process or store
//! per archive. Compare the entire HTTP request, including the bare CID,
//! before supplying any bytes. Close each reply so extra dials are observable.

use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsFd;
use std::time::{Duration, Instant};

use collective_host::{GetObjectRequest, OP_GET_OBJECT};
use collective_object::Cid;
use nix::poll::{PollFd, PollFlags, poll};

use super::process::Exchange;
use super::{Error, Json, Member, check, elapsed, object};

const WAIT: Duration = Duration::from_secs(2);

// The simulation binary cannot link the HTTP implementation (ADR 0007).
// Use the same independent wire oracle as collective-cli/tests/walkthrough.
fn get(cid: &Cid, connection: &str) -> Vec<u8> {
    let payload = GetObjectRequest::new(cid.clone()).encode();
    let operation = OP_GET_OBJECT;
    let op = operation.as_str().as_bytes();
    let mut bytes = format!(
        "POST /v1/request HTTP/1.1\r\nHost: peer\r\nContent-Type: application/octet-stream\r\n\
         Content-Length: {}\r\nConnection: {connection}\r\n\r\n",
        1 + op.len() + payload.len()
    )
    .into_bytes();
    bytes.push(op.len() as u8);
    bytes.extend(op);
    bytes.extend_from_slice(&payload);
    bytes
}

fn header(status: &str, size: usize) -> String {
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/octet-stream\r\nContent-Length: {size}\r\nConnection: close\r\n\r\n"
    )
}

#[derive(Default)]
pub(super) struct Traffic {
    pub requests: u64,
    pub sent: u64,
    pub received: u64,
    pub wait_ns: u64,
    peak_body: usize,
}

impl Traffic {
    pub fn json(&self) -> Json {
        object([
            ("requests", Json::uint(self.requests)),
            ("request_bytes", Json::uint(self.sent)),
            ("reply_bytes", Json::uint(self.received)),
            ("wire_bytes", Json::uint(self.sent + self.received)),
            ("reply_wait_ns", Json::uint(self.wait_ns)),
            ("peak_reply_body_bytes", Json::uint(self.peak_body as u64)),
        ])
    }
}

pub(super) struct Sources {
    routes: BTreeMap<&'static str, TcpListener>,
    pub lost: Option<&'static str>,
}

pub(super) struct Reply {
    stream: TcpStream,
    start: Instant,
}

impl Sources {
    pub fn new() -> Result<Self, Error> {
        let mut routes = BTreeMap::new();
        for name in ["town", "music", "archives"] {
            let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
            listener.set_nonblocking(true)?;
            routes.insert(name, listener);
        }
        Ok(Self { routes, lost: None })
    }

    pub fn address(&self, name: &str) -> Result<SocketAddr, Error> {
        Ok(self
            .routes
            .get(name)
            .ok_or("unknown fixture source")?
            .local_addr()?)
    }

    pub fn quiet(&self) -> Result<(), Error> {
        for listener in self.routes.values() {
            check(
                matches!(listener.accept(), Err(e) if e.kind() == ErrorKind::WouldBlock),
                "unexpected peer traffic",
            )?;
        }
        Ok(())
    }

    /// The control reply can win only on a local refusal. Never serve the
    /// requested CID through another route, even when its bytes are shared.
    pub fn accept(
        &self,
        source: &str,
        cid: &Cid,
        client: &Exchange,
        traffic: &mut Traffic,
    ) -> Result<Option<Reply>, Error> {
        let listener = self.routes.get(source).ok_or("unknown fixture source")?;
        let mut fds = [
            PollFd::new(listener.as_fd(), PollFlags::POLLIN),
            PollFd::new(client.stream.as_fd(), PollFlags::POLLIN),
        ];
        if poll(&mut fds, 2000_u16)? == 0 {
            return Err("missing expected peer contact or owner reply".into());
        }
        if !fds[0]
            .revents()
            .is_some_and(|f| f.contains(PollFlags::POLLIN))
        {
            return Ok(None);
        }
        let (mut stream, _) = listener.accept()?;
        let start = Instant::now();
        stream.set_nonblocking(false)?;
        stream.set_read_timeout(Some(WAIT))?;
        stream.set_write_timeout(Some(WAIT))?;
        let expected = get(cid, "keep-alive");
        let mut bytes = vec![0; expected.len()];
        stream.read_exact(&mut bytes)?;
        traffic.requests += 1;
        traffic.sent += bytes.len() as u64;
        check(bytes == expected, "unexpected peer operation or object")?;
        Ok(Some(Reply { stream, start }))
    }
}

fn is_peer_closed(kind: ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::NotConnected
    )
}

impl Reply {
    #[cfg(test)]
    pub(super) fn from_stream(stream: TcpStream) -> Self {
        Self {
            stream,
            start: Instant::now(),
        }
    }

    fn closed(&mut self) -> Result<(), Error> {
        check(
            self.stream.read(&mut [0])? == 0,
            "connection still active or extra peer request",
        )
    }

    pub fn supply(mut self, bytes: Option<&[u8]>, traffic: &mut Traffic) -> Result<(), Error> {
        if let Some(bytes) = bytes {
            let head = header("200 OK", bytes.len());
            self.stream.write_all(head.as_bytes())?;
            self.stream.write_all(bytes)?;
            traffic.received += (head.len() + bytes.len()) as u64;
            traffic.peak_body = traffic.peak_body.max(bytes.len());
        }
        traffic.wait_ns += elapsed(self.start);
        self.stream.shutdown(Shutdown::Write)?;
        self.closed()
    }

    pub fn cancelled(&mut self, traffic: &mut Traffic) -> Result<(), Error> {
        self.closed()?;
        traffic.wait_ns += elapsed(self.start);
        Ok(())
    }

    /// Count even a partial late write, separately from completed reads.
    pub fn late(mut self, bytes: &[u8], traffic: &mut Traffic) -> Result<(), Error> {
        let mut reply = header("200 OK", bytes.len()).into_bytes();
        reply.extend_from_slice(bytes);
        match self.stream.write(&reply) {
            Ok(n) => traffic.received += n as u64,
            Err(e) if is_peer_closed(e.kind()) => {}
            Err(e) => return Err(e.into()),
        }
        match self.stream.read(&mut [0]) {
            Ok(0) => Ok(()),
            Ok(_) => Err("connection still active or extra peer request".into()),
            Err(e) if is_peer_closed(e.kind()) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

pub(super) fn share(
    address: SocketAddr,
    cid: &Cid,
    member: Option<&Member>,
    traffic: &mut Traffic,
) -> Result<(), Error> {
    let start = Instant::now();
    let mut stream = TcpStream::connect_timeout(&address, WAIT)?;
    stream.set_read_timeout(Some(WAIT))?;
    stream.set_write_timeout(Some(WAIT))?;
    let request = get(cid, "close");
    stream.write_all(&request)?;
    traffic.requests += 1;
    traffic.sent += request.len() as u64;
    let (status, raw) = if let Some(m) = member {
        (
            "200 OK",
            m.inline.get(cid).ok_or("unknown notices object")?.as_ref(),
        )
    } else {
        ("404 Not Found", &[][..])
    };
    let head = header(status, raw.len());
    let mut reply = Vec::new();
    stream
        .take((head.len() + raw.len() + 1) as u64)
        .read_to_end(&mut reply)?;
    traffic.received += reply.len() as u64;
    traffic.peak_body = traffic.peak_body.max(raw.len());
    traffic.wait_ns += elapsed(start);
    check(
        reply.strip_prefix(head.as_bytes()) == Some(raw),
        "wrong share bytes or unauthorized reader data",
    )?;
    if member.is_some() {
        cid.verify_raw_bytes(&reply[head.len()..])?;
    }
    Ok(())
}
