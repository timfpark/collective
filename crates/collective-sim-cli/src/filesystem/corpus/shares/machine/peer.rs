//! External loopback observer. Match the walkthrough's exact HTTP messages;
//! the simulator binary cannot link the production HTTP adapter (ADR 0007).

use std::io::{ErrorKind, Read as _, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream};
use std::time::Instant;

use collective_fs::draft::link::PublicLink;
use collective_host::{GetObjectRequest, OP_GET_OBJECT};
use collective_transport::DEFAULT_MAX_RESPONSE_BYTES;
use socket2::{Domain, Socket, Type};

use super::process::Host;
use super::*;

fn request(cid: &Cid, connection: &str) -> Vec<u8> {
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
    bytes.extend_from_slice(op);
    bytes.extend_from_slice(&payload);
    bytes
}

fn header(len: usize, connection: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\n\
        Content-Length: {len}\r\nConnection: {connection}\r\n\r\n"
    )
    .into_bytes()
}

fn bounded(stream: TcpStream) -> Result<TcpStream> {
    stream.set_read_timeout(Some(WAIT))?;
    stream.set_write_timeout(Some(WAIT))?;
    Ok(stream)
}

pub(super) fn connect(link: &PublicLink) -> Result<TcpStream> {
    check(
        link.peer().ip() == Ipv4Addr::LOCALHOST,
        "non-loopback listener",
    )?;
    bounded(TcpStream::connect_timeout(&link.peer(), WAIT)?)
}

pub(super) fn closed(addr: SocketAddr) -> Result<()> {
    check(
        matches!(TcpStream::connect_timeout(&addr, WAIT), Err(e) if e.kind() == ErrorKind::ConnectionRefused),
        "withdrawn listener still reachable",
    )
}

fn expect_bytes(stream: &mut TcpStream, expected: &[u8]) -> Result<()> {
    let mut actual = vec![0; expected.len()];
    stream.read_exact(&mut actual)?;
    check(actual == expected, "unexpected peer frame")
}

pub(super) fn read_object(stream: &mut TcpStream, tree: &Tree, cid: &Cid) -> Result<u64> {
    stream.write_all(&request(cid, "keep-alive"))?;
    let expected = &tree.objects[cid];
    expect_bytes(stream, &header(expected.len(), "keep-alive"))?;
    let mut received = vec![0; expected.len()];
    stream.read_exact(&mut received)?;
    cid.verify_raw_bytes(&received)?;
    check(received == **expected, "wrong transfer bytes")?;
    Ok(received.len() as u64)
}

pub(super) fn probe(link: &PublicLink, cid: &Cid, expect: Expect) -> Result<Option<Vec<u8>>> {
    let mut stream = connect(link)?;
    stream.write_all(&request(cid, "close"))?;
    let mut reply = Vec::new();
    stream
        .take((8192 + DEFAULT_MAX_RESPONSE_BYTES + 1) as u64)
        .read_to_end(&mut reply)?;
    let end = reply
        .windows(4)
        .position(|s| s == b"\r\n\r\n")
        .ok_or("no peer response head")?
        + 4;
    check(end <= 8192, "oversized response head")?;
    if expect == Expect::Exact {
        let len = reply.len() - end;
        check(
            len <= DEFAULT_MAX_RESPONSE_BYTES && reply[..end] == header(len, "close"),
            "invalid successful reply",
        )?;
        return Ok(Some(reply.split_off(end)));
    }
    let status: &[u8] = if expect == Expect::Busy {
        b"HTTP/1.1 429 "
    } else {
        b"HTTP/1.1 404 "
    };
    check(
        reply.starts_with(status) && end == reply.len(),
        "wrong denial or leaked body",
    )?;
    Ok(None)
}

pub(super) fn stale(mut stream: TcpStream, cid: &Cid) -> Result<()> {
    if let Err(e) = stream.write_all(&request(cid, "keep-alive")) {
        check(
            matches!(
                e.kind(),
                ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::NotConnected
            ),
            "unknown stale write",
        )?;
    }
    match stream.read(&mut [0]) {
        Ok(0) => Ok(()),
        Err(e) if e.kind() == ErrorKind::ConnectionReset => Ok(()),
        _ => Err("stale socket returned bytes or survived withdrawal".into()),
    }
}

pub(super) struct Blocked {
    stream: TcpStream,
    expected: Vec<u8>,
    prefix: Vec<u8>,
    pub dispatched: usize,
}

impl Blocked {
    /// A small receive window does not prove that the OS blocked a write.
    /// Issue another GET only if the previous one released its delivery lease.
    /// A separate 429 check confirms both leases stay held through other work.
    pub fn start(link: &PublicLink, tree: &Tree, host: &Host, held: usize) -> Result<Self> {
        check(
            link.peer().ip() == Ipv4Addr::LOCALHOST,
            "non-loopback listener",
        )?;
        // Negotiate the small window in the handshake, before the sender
        // can fill an auto-sized loopback buffer.
        let socket = Socket::new(Domain::IPV4, Type::STREAM, None)?;
        socket.set_recv_buffer_size(4096)?;
        socket.connect_timeout(&link.peer().into(), WAIT)?;
        let mut stream = bounded(socket.into())?;
        let cid = tree.large();
        let raw = &tree.objects[cid];
        let mut expected = header(raw.len(), "keep-alive");
        let mut prefix = expected.clone();
        prefix.push(raw[0]);
        expected.extend_from_slice(raw);
        for dispatched in 1..=16 {
            stream.write_all(&request(cid, "keep-alive"))?;
            if dispatched == 1 {
                expect_bytes(&mut stream, &prefix)?;
            }
            let start = Instant::now();
            let mut previous = None;
            loop {
                std::thread::sleep(Duration::from_millis(50));
                let (_, sample) = host.status()?;
                let active = number(&sample, "reads")? as usize;
                if active == held {
                    break;
                }
                check(
                    active == held + 1 && start.elapsed() < WAIT,
                    "unstable concurrent delivery",
                )?;
                let sent = number(&sample, "tx_bytes")?;
                if previous.replace(sent) == Some(sent) {
                    return Ok(Self {
                        stream,
                        expected,
                        prefix,
                        dispatched,
                    });
                }
            }
        }
        Err("could not establish backpressure; no stalled result".into())
    }

    pub fn drain(self) -> Result<u64> {
        // The kernel may still deliver an already queued prefix, but not a
        // complete final response or even one byte from a different grant.
        let limit = self.dispatched * self.expected.len();
        let mut data = self.prefix;
        if let Err(e) = self
            .stream
            .take((limit - data.len()) as u64)
            .read_to_end(&mut data)
            && e.kind() != ErrorKind::ConnectionReset
        {
            return Err(e.into());
        }
        check(
            data.len() < limit
                && data
                    .chunks(self.expected.len())
                    .all(|c| self.expected.starts_with(c)),
            "completed or changed a cancelled reply",
        )?;
        Ok(data.len() as u64)
    }
}

pub(super) struct Music(TcpListener);

impl Music {
    pub fn bind() -> Result<Self> {
        let socket = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        socket.set_nonblocking(true)?;
        Ok(Self(socket))
    }

    fn supply(&self, cid: &Cid, mut raw: Vec<u8>, corrupt: bool) -> Result<()> {
        let start = Instant::now();
        let mut stream = loop {
            match self.0.accept() {
                Ok((stream, peer)) if peer.ip() == Ipv4Addr::LOCALHOST => break bounded(stream)?,
                Err(e) if e.kind() == ErrorKind::WouldBlock && start.elapsed() < WAIT => pause()?,
                _ => return Err("unexpected or missing independent read".into()),
            }
        };
        stream.set_nonblocking(false)?;
        expect_bytes(&mut stream, &request(cid, "keep-alive"))?;
        if corrupt {
            raw[0] ^= 1;
        }
        stream.write_all(&header(raw.len(), "close"))?;
        stream.write_all(&raw)?;
        check(
            stream.read(&mut [0])? == 0,
            "unexpected traffic on reader connection",
        )
    }

    pub fn check_idle(&self) -> Result<()> {
        check(
            matches!(self.0.accept(), Err(e) if e.kind() == ErrorKind::WouldBlock),
            "unexpected reader dial",
        )
    }

    pub fn perform(&self, op: Read, host: &Host, music: &Tree) -> Result<()> {
        let link = PublicLink::new(music.root.clone(), "music", self.0.local_addr()?)
            .map_err(|_| "invalid synthetic music link")?;
        match op {
            Read::Join => {
                let mut child = host.client(&["join", &link.to_string()])?;
                self.supply(&music.root, music.objects[&music.root].to_vec(), false)?;
                let out = child.wait(0)?;
                check(
                    out.stdout.is_empty()
                        && out
                            .stderr
                            .contains(&format!("Joined music at {}", music.root)),
                    "wrong independent join",
                )?;
            }
            Read::Cold | Read::Warm | Read::Corrupt => {
                let mut child = host.client(&["open", "music/page-07.txt"])?;
                if op != Read::Warm {
                    let (cid, raw) = music
                        .objects
                        .iter()
                        .find(|(cid, _)| *cid != &music.root)
                        .ok_or("missing music file")?;
                    self.supply(cid, raw.to_vec(), op == Read::Corrupt)?;
                }
                if op == Read::Corrupt {
                    let failed = child.wait(6)?;
                    check(
                        failed.stdout.is_empty()
                            && failed.stderr.contains("Integrity failure")
                            && !failed.stderr.contains("VERIFIED"),
                        "corrupt read accepted",
                    )?;
                } else {
                    let out = child.wait(0)?;
                    check(
                        out.stdout.as_bytes() == &*music.page
                            && out.stderr.contains(&format!(
                                "VERIFIED music/page-07.txt against {}",
                                music.root
                            )),
                        "wrong joined read",
                    )?;
                }
            }
            Read::Leave => {
                host.run(&["leave", "music"])?;
            }
        }
        self.check_idle()
    }
}
