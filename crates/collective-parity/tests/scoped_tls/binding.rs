//! ADR 0022 test binding, not a published wire format. Both sides know
//! the test identities locally. The only setup records inside TLS are the
//! server signature, explicit caller response and acceptance byte, in order.

use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use aws_lc_rs::signature::{ED25519, UnparsedPublicKey};
use collective_runtime::{CancellationToken, Clock, DropGuard, InstantNs, select_biased};
use collective_transport::{
    AcceptedStream, BoxAsyncStream, Bytes, ChannelBinding, ClientIdentity, ClientRole,
    ContactScope, EndpointDescriptor, Permission, ProofDirection, ScopedPeer, ServingRole,
    SessionAcceptor, SessionBinding, SessionProofs, SessionTarget, SessionValidity,
    SessionVerifier, TransportError, TransportKind, box_async_stream,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_rustls::TlsStream;
use tokio_rustls::rustls::ClientConfig;
use tokio_util::compat::{FuturesAsyncReadCompatExt, TokioAsyncReadCompatExt};

use super::fixture::{Credential, Sign};
use super::tls;
use ProofDirection::{ClientToServer, ServerToClient};
use TransportError::Rejected;

const ANONYMOUS: u8 = 0;
const NAMED: u8 = 1;
const ACCEPTED: u8 = 2;

/// The identity policy double pins the key for each role, independently
/// of the adapter certificate. Absence of a caller key is an explicit
/// policy choice, never an outcome of signature verification.
#[derive(Clone)]
pub struct Identities {
    pub server: ScopedPeer,
    pub descriptor: EndpointDescriptor,
    pub serving: Credential,
    pub client: ClientIdentity,
    pub caller: Option<Credential>,
}

impl Identities {
    fn check(&self, target: &SessionTarget, client: &ClientIdentity) -> Result<(), TransportError> {
        if target.server != self.server
            || target.server.scope != ContactScope::PublicDirect
            || target.server.role != ServingRole::Server
            || target.endpoint.descriptor != self.descriptor
            || self.descriptor.kind() != TransportKind::DirectTcp
            || target.endpoint.adapter_id.is_none()
            || client != &self.client
            || client.role != ClientRole::Reader
            || client.peer_id == self.server.peer_id
            || self
                .caller
                .as_ref()
                .is_some_and(|c| c.public == self.serving.public)
        {
            return Err(Rejected);
        }
        Ok(())
    }

    fn lease(&self, route: &SessionValidity, cancel: CancellationToken) -> SessionValidity {
        let mut lease = route
            .clone()
            .cancelled_by(cancel)
            .limited_by(self.serving.permission.clone());
        if let Some(caller) = &self.caller {
            lease = lease.limited_by(caller.permission.clone());
        }
        lease
    }

    fn message(
        &self,
        binding: &SessionBinding,
        direction: ProofDirection,
    ) -> Result<Vec<u8>, TransportError> {
        let target = &binding.target;
        self.check(target, &binding.client)?;
        // Only this scope, transport and pair of roles pass check(). Lengths
        // make adjacent opaque names, keys and body identifiers unambiguous.
        let mut message = b"collective-parity/v1/public-direct/direct-tcp/tls1.3/".to_vec();
        message.extend_from_slice(match direction {
            ServerToClient => b"server-to-reader",
            ClientToServer => b"reader-to-server",
        });
        message.push(if self.caller.is_some() {
            NAMED
        } else {
            ANONYMOUS
        });
        message.extend_from_slice(&target.revision.revision.to_be_bytes());
        for field in [
            tls::ALPN,
            target.server.peer_id.as_bytes(),
            &self.serving.public,
            &target.revision.body_id,
            target.endpoint.descriptor.as_bytes(),
            target.endpoint.adapter_id.as_deref().ok_or(Rejected)?,
            binding.client.peer_id.as_bytes(),
            self.caller.as_ref().map_or(&[][..], |c| &c.public),
            &binding.connection,
        ] {
            let len = u16::try_from(field.len()).map_err(|_| Rejected)?;
            message.extend_from_slice(&len.to_be_bytes());
            message.extend_from_slice(field);
        }
        Ok(message)
    }
}

impl SessionVerifier for Identities {
    fn verify(
        &self,
        binding: &SessionBinding,
        direction: ProofDirection,
        proof: &[u8],
    ) -> Option<Permission> {
        let credential = match direction {
            ServerToClient => &self.serving,
            ClientToServer => self.caller.as_ref()?,
        };
        let message = self.message(binding, direction).ok()?;
        UnparsedPublicKey::new(&ED25519, &credential.public)
            .verify(&message, proof)
            .ok()?;
        Some(credential.permission.clone())
    }
}

async fn send(io: &mut (impl AsyncWrite + Unpin), frame: &[u8]) -> Result<(), TransportError> {
    io.write_all(frame).await.map_err(tls::failure)?;
    io.flush().await.map_err(tls::failure)
}

#[derive(Clone)]
pub struct Client {
    pub tls: Arc<ClientConfig>,
    pub identities: Arc<Identities>,
    pub sign: Option<Sign>,
}

pub struct Outgoing<S> {
    pub io: TlsStream<S>,
    pub channel: ChannelBinding,
    pub proofs: SessionProofs,
    pub close: DropGuard,
}

impl Client {
    pub fn check(
        &self,
        target: &SessionTarget,
        client: &ClientIdentity,
    ) -> Result<(), TransportError> {
        self.identities.check(target, client)?;
        if self.sign.is_some() != self.identities.caller.is_some() {
            return Err(Rejected);
        }
        Ok(())
    }

    /// `TransportRouter::open_session` bounds the whole dial and verifies
    /// both proofs again against its own selection before exposing a call.
    pub async fn connect<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        io: S,
        target: &SessionTarget,
        client: &ClientIdentity,
        route: &SessionValidity,
        cancel: CancellationToken,
    ) -> Result<Outgoing<S>, TransportError> {
        self.check(target, client)?;
        let lease = self.identities.lease(route, cancel);
        lease
            .guard(async {
                let (mut io, channel) =
                    tls::connect(&self.tls, io, &self.identities.descriptor, &target.endpoint)
                        .await?;
                let close = channel.disconnected.drop_guard();
                let binding = SessionBinding {
                    target: target.clone(),
                    client: client.clone(),
                    connection: channel.connection.clone(),
                };
                let mut server = [0; 64];
                io.read_exact(&mut server).await.map_err(tls::failure)?;
                self.identities
                    .verify(&binding, ServerToClient, &server)
                    .ok_or(Rejected)?;
                lease.check()?;

                let mut response = [ANONYMOUS; 65];
                let caller_proof = if let Some(sign) = &self.sign {
                    let signature = sign(&self.identities.message(&binding, ClientToServer)?);
                    response[0] = NAMED;
                    response[1..].copy_from_slice(&signature);
                    Some(Bytes::copy_from_slice(&signature))
                } else {
                    None
                };
                lease.check()?;
                send(&mut io, &response).await?;
                if io.read_u8().await.map_err(tls::failure)? != ACCEPTED {
                    return Err(Rejected);
                }
                Ok(Outgoing {
                    io,
                    channel,
                    proofs: SessionProofs {
                        server_proof: Bytes::copy_from_slice(&server),
                        caller_proof,
                    },
                    close,
                })
            })
            .await
    }
}

pub struct Server {
    pub tls: tls::Server,
    pub listener: SessionAcceptor,
    pub identities: Arc<Identities>,
    pub sign: Sign,
}

pub struct Incoming {
    pub accepted: AcceptedStream,
    _close: DropGuard,
}

impl Server {
    pub async fn accept<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        &self,
        io: S,
        clock: &dyn Clock,
        deadline: InstantNs,
        cancel: CancellationToken,
    ) -> Result<Incoming, TransportError> {
        self.accept_with(io, clock, deadline, cancel, std::convert::identity)
            .await
    }

    /// Observe only application I/O. The confirmation byte still goes
    /// directly to the same TLS connection, outside the HTTP counters.
    pub async fn accept_with<S: AsyncRead + AsyncWrite + Unpin + Send + 'static>(
        &self,
        io: S,
        clock: &dyn Clock,
        deadline: InstantNs,
        cancel: CancellationToken,
        observe: impl FnOnce(BoxAsyncStream) -> BoxAsyncStream,
    ) -> Result<Incoming, TransportError> {
        let target = self.listener.target();
        let client = &self.identities.client;
        self.identities.check(target, client)?;
        if self.tls.endpoint != target.endpoint {
            return Err(Rejected);
        }
        let lease = self
            .identities
            .lease(self.listener.validity(), cancel.clone());
        let handshake = lease.guard(async {
            let (mut io, channel) = self.tls.accept(io).await?;
            let close = channel.disconnected.drop_guard();
            let binding = SessionBinding {
                target: target.clone(),
                client: client.clone(),
                connection: channel.connection.clone(),
            };
            let proof = (self.sign)(&self.identities.message(&binding, ServerToClient)?);
            lease.check()?;
            send(&mut io, &proof).await?;
            let mut response = [0; 65];
            io.read_exact(&mut response).await.map_err(tls::failure)?;
            let caller_proof = match (response[0], &self.identities.caller) {
                (NAMED, Some(_)) => Some(Bytes::copy_from_slice(&response[1..])),
                (ANONYMOUS, None) if response[1..] == [0; 64] => None,
                _ => return Err(Rejected),
            };
            let proofs = SessionProofs {
                server_proof: Bytes::copy_from_slice(&proof),
                caller_proof,
            };
            let io = Confirming(Arc::new(Mutex::new(box_async_stream(io.compat()))));
            let application = observe(box_async_stream(io.clone()));
            let accepted = AcceptedStream::new(application, TransportKind::DirectTcp)
                .authenticate(&self.listener, client.clone(), &channel, &proofs)?;
            let context = accepted.peer_context(cancel);
            let session = context.admitted_by(&self.listener)?;
            // Don't let the dialer write a request while the caller's
            // evidence is still unverified, including on an anonymous path.
            session
                .validity()
                .guard(send(&mut io.compat(), &[ACCEPTED]))
                .await?;
            Ok(Incoming {
                accepted,
                _close: close,
            })
        });
        let result = select_biased! {
            _ = clock.sleep_until(deadline) => return Err(TransportError::TimedOut),
            result = handshake => result,
        };
        if clock.now() >= deadline {
            return Err(TransportError::TimedOut);
        }
        result
    }
}

// Authentication consumes the stream. Keep a writer just long enough to
// confirm acceptance, then hand the original authenticated stream to framing.
#[derive(Clone)]
struct Confirming(Arc<Mutex<BoxAsyncStream>>);

impl collective_transport::AsyncRead for Confirming {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.0.lock().unwrap().as_mut().poll_read(cx, buf)
    }
}

impl collective_transport::AsyncWrite for Confirming {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.0.lock().unwrap().as_mut().poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.lock().unwrap().as_mut().poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.lock().unwrap().as_mut().poll_close(cx)
    }
}
