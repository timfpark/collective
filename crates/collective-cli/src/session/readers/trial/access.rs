//! Admit one root, or deliver a complete checked read. No fixture, oracle,
//! additional object store or persistent connection in the catalog adapter.

use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use collective_fs::draft::directory::EntryKind;
use collective_fs::draft::membership::{Output, PeerError, Policy, Request, Source};
use collective_host::{GetObjectRequest, OP_GET_OBJECT};
use collective_http::{HttpPeerTransport, LoopbackTcpDialer};
use collective_object::Cid;
use collective_runtime::{BoxFuture, Clock, DurationNs};
use collective_tokio::TokioClock;
use collective_transport::{
    CallOptions, EndpointDescriptor, EndpointTransport, PeerId, TransportError, TransportKind,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::time::timeout;

use super::{Action, Fault, Worker, invalid, receive, send};
use crate::control::{Rejection, Response, deliver};
use crate::session::{Join, reader, tor_only};

struct Direct(Arc<TokioClock>);

impl Source for Direct {
    fn policy(&self) -> Policy {
        if tor_only() {
            Policy::TorOnly
        } else {
            Policy::DirectLoopback
        }
    }

    fn clock(&self) -> &dyn Clock {
        self.0.as_ref()
    }

    fn fetch<'a>(
        &'a self,
        peer: SocketAddr,
        cid: &'a Cid,
    ) -> BoxFuture<'a, Result<Arc<[u8]>, PeerError>> {
        Box::pin(async move {
            HttpPeerTransport::new(LoopbackTcpDialer, self.0.clone(), 1, 1)
                .request_endpoint(
                    &PeerId::from_static(b"snapshot-source"),
                    &EndpointDescriptor::new(TransportKind::DirectTcp, peer.to_string()),
                    OP_GET_OBJECT,
                    GetObjectRequest::new(cid.clone()).encode(),
                    CallOptions::default().with_timeout(DurationNs::from_secs(1)),
                )
                .await
                .map(|bytes| Arc::from(bytes.as_ref()))
                .map_err(|e| match e {
                    TransportError::NotFound => PeerError::NotHeld,
                    TransportError::Unreachable => PeerError::Unreachable,
                    TransportError::TimedOut => PeerError::TimedOut,
                    _ => PeerError::Failed,
                })
        })
    }
}

fn rejected(reason: Rejection) -> &'static str {
    match reason {
        Rejection::ReaderLimit => "reader_limit",
        Rejection::Busy => "busy",
        Rejection::NotJoined => "not_joined",
        Rejection::NameAbsent => "absent",
        Rejection::InvalidDirectory => "not_directory",
        Rejection::NotHeld | Rejection::Unreachable => "unavailable",
        Rejection::Integrity => "integrity_failure",
        _ => "unexpected_rejection",
    }
}

fn fault(reason: Fault, joining: bool) -> &'static str {
    match reason {
        Fault::CatalogFull => "catalog_full",
        Fault::Busy => "busy",
        Fault::Cancelled => "cancelled",
        Fault::NotJoined => "not_joined",
        Fault::NameAbsent { .. } => "absent",
        Fault::Peer {
            source: PeerError::NotHeld | PeerError::Unreachable,
            ..
        } => "unavailable",
        Fault::Entity { source, .. } => match reader::entity_error(source) {
            Rejection::InvalidObject if joining => "not_directory",
            reason => rejected(reason),
        },
        _ => "unexpected_fault",
    }
}

async fn confirm(stream: &mut UnixStream, receipt: &str, attached: bool) -> io::Result<()> {
    if attached {
        send(stream, &format!("ready {receipt}")).await?;
        if receive(stream).await? != "commit" {
            return Err(invalid());
        }
    }
    Ok(())
}

impl Worker {
    async fn output(
        &self,
        writer: &mut (impl AsyncWriteExt + Unpin),
        root: &Cid,
        bytes: Vec<u8>,
    ) -> io::Result<()> {
        self.peak_output
            .set(self.peak_output.get().max(bytes.capacity()));
        send(writer, &format!("verified {root} {}", bytes.len())).await?;
        writer.write_all(&bytes).await
    }

    pub(super) async fn join(
        &self,
        stream: &mut UnixStream,
        arg: &str,
        attached: bool,
    ) -> io::Result<()> {
        let join = Join::decode(arg.as_bytes()).map_err(|_| invalid())?;
        let receipt = |alias: &str, existing: bool| {
            let state = if existing { "already_joined" } else { "joined" };
            format!("{state} {alias} {}", join.link.root())
        };
        let reply = if let Some(c) = self.catalog() {
            let source = Direct(Arc::default());
            let proposal = match c.prepare(&source, &join.link, None).await {
                Ok(p) => p,
                Err(e) => return send(stream, fault(e, true)).await,
            };
            let r = proposal.receipt();
            if &r.root != join.link.root()
                || !r.already_joined && !join.link.allows_alias(&r.alias, c.status().joined + 1)
            {
                return Err(invalid());
            }
            confirm(stream, &receipt(&r.alias, r.already_joined), attached).await?;
            match proposal.commit() {
                Ok(r) => receipt(&r.alias, r.already_joined),
                Err(e) => fault(e, true).into(),
            }
        } else {
            let readers = &self.sessions.readers;
            let proposal = match readers
                .prepare(
                    &join,
                    self.sessions.foreground.as_ref(),
                    &self.sessions.handlers,
                )
                .await
            {
                Ok(p) => p,
                Err(e) => return send(stream, rejected(e)).await,
            };
            let (alias, _, existing) =
                reader::check(&join, &proposal.receipt).map_err(|_| invalid())?;
            let body = receipt(alias, existing);
            confirm(stream, &body, attached).await?;
            match readers.commit(proposal.change).await {
                Ok(_) => body,
                Err(e) => rejected(e).into(),
            }
        };
        send(stream, &reply).await
    }

    pub(super) async fn read(
        &self,
        stream: &mut UnixStream,
        verb: &str,
        arg: &str,
    ) -> io::Result<()> {
        let action = Action::parse(verb, arg).ok_or_else(invalid)?;
        let (mut client, mut writer) = stream.split();
        let work = async {
            if let Some(c) = self.catalog() {
                let path = arg.split_once('/').map_or("", |(_, path)| path);
                let request = if verb == "open" {
                    Request::Open(path)
                } else {
                    Request::List(path)
                };
                let source = Direct(Arc::default());
                let report = match c.select(&source, action.alias(), request) {
                    Ok(selected) => {
                        let sink = &mut writer;
                        selected
                            .deliver(|result| async move {
                                let bytes = match result.output {
                                    Output::File(bytes) => bytes,
                                    Output::Directory(directory) => {
                                        let mut lines = Vec::new();
                                        for entry in directory.entries() {
                                            lines.extend(entry.name.as_bytes());
                                            if entry.kind == EntryKind::Directory {
                                                lines.push(b'/');
                                            }
                                            lines.push(b'\n');
                                        }
                                        lines
                                    }
                                };
                                self.output(sink, &result.root, bytes).await
                            })
                            .await
                    }
                    Err(e) => Err(e),
                };
                match report {
                    Ok(sent) => sent,
                    Err(e) => send(&mut writer, fault(e, false)).await,
                }
            } else {
                let selected = match self.sessions.readers.select(&action) {
                    Ok(s) => s,
                    Err(e) => return send(&mut writer, rejected(e)).await,
                };
                let root = selected.binding.reader.root.clone();
                let (bytes, delivery) = match self.sessions.dispatch_selected(selected).await? {
                    Response::File(read) if read.root == root => (read.bytes, read.delivery),
                    Response::Listing(Ok(list)) => (Ok(list.lines), list.delivery),
                    Response::Reply(Err(Rejection::NotJoined)) => {
                        return send(&mut writer, "cancelled").await;
                    }
                    Response::Reply(Err(e)) | Response::Listing(Err(e)) => {
                        return send(&mut writer, rejected(e)).await;
                    }
                    _ => return Err(invalid()),
                };
                match bytes {
                    Ok(bytes) => {
                        timeout(
                            Duration::from_secs(15),
                            deliver(delivery, self.output(&mut writer, &root, bytes)),
                        )
                        .await?
                    }
                    Err(e) => send(&mut writer, rejected(e)).await,
                }
            }
        };
        tokio::select! {
            biased;
            _ = client.read_u8() => Err(io::ErrorKind::ConnectionAborted.into()),
            result = work => result,
        }
    }
}
