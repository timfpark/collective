//! Observe one snapshot's peer route. Normally close each reply so even
//! a dial without a request is observable between prompt actions.

use std::cell::Cell;
use std::io::{ErrorKind, Read, Write};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpListener, TcpStream};

use collective_host::{GetObjectRequest, OP_GET_OBJECT};
use collective_http::wire::{MAX_HEADER_BYTES, MEDIA_TYPE, REQUEST_PATH, encode_request_body};
use collective_object::Cid;
use collective_transport::DEFAULT_MAX_RESPONSE_BYTES;

use super::{WAIT, wait_for};

pub struct Observer {
    listener: TcpListener,
    requests: Cell<usize>,
}

impl Observer {
    pub fn bind() -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        listener.set_nonblocking(true).unwrap();
        Self {
            listener,
            requests: Cell::new(0),
        }
    }

    pub fn link(&self, root: &Cid) -> String {
        self.named_link("town", root)
    }

    pub fn named_link(&self, name: &str, root: &Cid) -> String {
        let peer = self.listener.local_addr().unwrap();
        format!("collective://public/{root}?draft=1&name={name}&peer={peer}")
    }

    pub fn expect_no_dials(&self) {
        assert_eq!(
            self.listener.accept().unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
    }

    pub fn take_requests(&self) -> usize {
        self.expect_no_dials();
        self.requests.replace(0)
    }

    pub fn expect_get(&self, cid: &Cid) -> TcpStream {
        let mut stream = wait_for(|| match self.listener.accept() {
            Ok((stream, _)) => Some(stream),
            Err(error) if error.kind() == ErrorKind::WouldBlock => None,
            Err(error) => panic!("accepting reader: {error}"),
        });
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(WAIT)).unwrap();
        stream.set_write_timeout(Some(WAIT)).unwrap();
        let expected = get(cid, "keep-alive");
        let mut actual = vec![0; expected.len()];
        stream.read_exact(&mut actual).unwrap();
        assert_eq!(actual, expected, "expected only GetObject({cid})");
        self.requests.set(self.requests.get() + 1);
        stream
    }

    /// Ask the installed publisher for the exact requested object. Never
    /// serve a local copy, even when the reader asks for the same CID again.
    pub fn forward(&self, publisher: SocketAddr, cid: &Cid) -> Vec<u8> {
        let mut reader = self.expect_get(cid);
        let (mut reply, start) = fetch(publisher, cid);
        cid.verify_raw_bytes(&reply[start..]).unwrap();
        reader.write_all(&reply).unwrap();
        expect_eof(reader);
        reply.split_off(start)
    }

    pub fn supply(&self, cid: &Cid, raw: &[u8]) {
        let reader = self.reply(cid, raw, "close");
        expect_eof(reader);
    }

    pub fn reply(&self, cid: &Cid, raw: &[u8], connection: &str) -> TcpStream {
        let mut reader = self.expect_get(cid);
        write!(
            reader,
            "HTTP/1.1 200 OK\r\nContent-Type: {MEDIA_TYPE}\r\nContent-Length: {}\r\n\
             Connection: {connection}\r\n\r\n",
            raw.len()
        )
        .unwrap();
        reader.write_all(raw).unwrap();
        reader
    }

    pub fn unavailable(&self, publisher: SocketAddr, cid: &Cid) {
        let reader = self.expect_get(cid);
        assert_closed(publisher);
        // Propagate the refused upstream connection as EOF, not a 404.
        expect_eof(reader);
    }
}

fn fetch(publisher: SocketAddr, cid: &Cid) -> (Vec<u8>, usize) {
    let mut upstream = TcpStream::connect_timeout(&publisher, WAIT).unwrap();
    upstream.set_read_timeout(Some(WAIT)).unwrap();
    upstream.set_write_timeout(Some(WAIT)).unwrap();
    upstream.write_all(&get(cid, "close")).unwrap();
    let mut reply = Vec::new();
    upstream
        .take((MAX_HEADER_BYTES + DEFAULT_MAX_RESPONSE_BYTES) as u64)
        .read_to_end(&mut reply)
        .unwrap();
    let start = reply.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
    (reply, start)
}

pub fn assert_not_held(publisher: SocketAddr, cid: &Cid) {
    let (reply, start) = fetch(publisher, cid);
    assert!(
        reply.starts_with(b"HTTP/1.1 404 "),
        "expected 404 for {cid}"
    );
    assert_eq!(reply.len(), start, "unexpected response body for {cid}");
}

pub fn get(cid: &Cid, connection: &str) -> Vec<u8> {
    let payload = GetObjectRequest::new(cid.clone()).encode();
    let body = encode_request_body(&OP_GET_OBJECT, &payload).unwrap();
    let mut request = format!(
        "POST {REQUEST_PATH} HTTP/1.1\r\nHost: peer\r\nContent-Type: {MEDIA_TYPE}\r\n\
         Content-Length: {}\r\nConnection: {connection}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    request.extend_from_slice(&body);
    request
}

fn expect_eof(mut reader: TcpStream) {
    reader.shutdown(Shutdown::Write).unwrap();
    assert_eq!(
        reader.read(&mut [0]).unwrap(),
        0,
        "reader sent extra traffic (announcement or cached bytes)"
    );
}

pub fn expect_no_reply(mut reader: TcpStream) {
    match reader.read(&mut [0]) {
        Ok(0) => {}
        Err(error) if error.kind() == ErrorKind::ConnectionReset => {}
        other => panic!("expected the reader to close without re-serving: {other:?}"),
    }
}

pub fn assert_closed(address: SocketAddr) {
    assert_eq!(
        TcpStream::connect_timeout(&address, WAIT)
            .unwrap_err()
            .kind(),
        ErrorKind::ConnectionRefused
    );
}

// Count the process's actual sockets, not the addresses it chose to print.
// The confirmed publisher is a positive control for the same inspection.
#[cfg(target_os = "macos")]
pub fn network_sockets(pid: u32) -> usize {
    let output = std::process::Command::new("/usr/sbin/lsof")
        .args(["-nP", "-p", &pid.to_string(), "-Ft"])
        .output()
        .unwrap();
    assert!(output.status.success(), "cannot inspect process {pid}");
    let files = String::from_utf8(output.stdout).unwrap();
    assert!(files.lines().any(|line| line == "tunix"));
    files
        .lines()
        .filter(|line| matches!(*line, "tIPv4" | "tIPv6"))
        .count()
}

#[cfg(target_os = "linux")]
pub fn network_sockets(pid: u32) -> usize {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::PathBuf;

    let process = PathBuf::from(format!("/proc/{pid}"));
    // Exclude Unix sockets (including control and captured stdio) by inode.
    let unix = fs::read(process.join("net/unix")).unwrap();
    let local: BTreeSet<_> = String::from_utf8_lossy(&unix)
        .lines()
        .skip(1)
        .map(|line| format!("socket:[{}]", line.split_ascii_whitespace().nth(6).unwrap()))
        .collect();
    fs::read_dir(process.join("fd"))
        .unwrap()
        .map(|fd| fs::read_link(fd.unwrap().path()).unwrap())
        .filter(|path| {
            path.to_str()
                .is_some_and(|name| name.starts_with("socket:[") && !local.contains(name))
        })
        .count()
}
