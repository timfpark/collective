//! TLS over a supplied stream. The test service name is checked, never resolved.

use std::fmt::Debug;
use std::io;
use std::sync::Arc;
use std::time::Duration;

use collective_runtime::{CancellationToken, Clock, DurationNs, InstantNs};
use collective_transport::{
    Bytes, ChannelBinding, ContactEndpoint, EndpointDescriptor, TransportError,
};
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, ExtendedKeyUsagePurpose, IsCa, KeyPair,
    KeyUsagePurpose,
};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_rustls::rustls::{
    ClientConfig, HandshakeKind, ProtocolVersion, RootCertStore, ServerConfig,
    client::Resumption,
    crypto::aws_lc_rs::default_provider,
    pki_types::{CertificateDer, PrivatePkcs8KeyDer, ServerName, UnixTime},
    server::{NoServerSessionStorage, ParsedCertificate},
    time_provider::TimeProvider,
    version::TLS13,
};
use tokio_rustls::{TlsAcceptor, TlsConnector, TlsStream};

pub const SERVICE: &str = "parity.invalid";
pub const ALPN: &[u8] = b"collective-parity/1";
const EXPORTER: &[u8] = b"EXPORTER-Channel-Binding";

#[derive(Debug)]
struct TestTime<C>(Arc<C>);

fn epoch() -> i64 {
    rcgen::date_time_ymd(2026, 1, 1).unix_timestamp()
}

impl<C: Clock + Debug> TimeProvider for TestTime<C> {
    fn current_time(&self) -> Option<UnixTime> {
        Some(UnixTime::since_unix_epoch(
            Duration::from_secs(epoch().try_into().ok()?)
                + Duration::from_nanos(self.0.now().as_nanos()),
        ))
    }
}

#[derive(Clone)]
pub struct Server {
    tls: TlsAcceptor,
    pub endpoint: ContactEndpoint,
    pub valid_until: InstantNs,
}

fn endpoint(
    descriptor: EndpointDescriptor,
    leaf: &CertificateDer<'_>,
) -> Result<ContactEndpoint, TransportError> {
    let key = ParsedCertificate::try_from(leaf)
        .map_err(|_| TransportError::Rejected)?
        .subject_public_key_info();
    Ok(ContactEndpoint {
        descriptor,
        adapter_id: Some(Bytes::copy_from_slice(key.as_ref())),
    })
}

/// Generate a dedicated trust root and one leaf in memory. Only the leaf's
/// public key (SubjectPublicKeyInfo) is selected by the contact policy.
pub fn issue(
    clock: Arc<impl Clock + Debug + 'static>,
    descriptor: EndpointDescriptor,
    leaf: CertificateParams,
) -> (ClientConfig, Server) {
    let time = Arc::new(TestTime(clock));
    let lifetime = leaf.not_after.unix_timestamp() - epoch();
    let valid_until = InstantNs::ZERO.saturating_add(DurationNs::from_secs(lifetime.max(0) as u64));
    let (root, server) = issue_server(time.clone(), descriptor, leaf, valid_until).unwrap();
    (client(time, root).unwrap(), server)
}

/// Only the public test root needs to cross the process boundary.
pub fn issue_server(
    time: Arc<dyn TimeProvider>,
    descriptor: EndpointDescriptor,
    mut leaf: CertificateParams,
    valid_until: InstantNs,
) -> Result<(CertificateDer<'static>, Server), TransportError> {
    let failed = |_| TransportError::Rejected;
    let mut ca = CertificateParams::default();
    ca.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
    ca.key_usages = vec![KeyUsagePurpose::KeyCertSign];
    let issuer =
        CertifiedIssuer::self_signed(ca, KeyPair::generate().map_err(failed)?).map_err(failed)?;
    let key = KeyPair::generate().map_err(failed)?;
    leaf.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let certificate = leaf.signed_by(&key, &issuer).map_err(failed)?;
    let endpoint = endpoint(descriptor, certificate.der())?;
    let mut server = ServerConfig::builder_with_details(Arc::new(default_provider()), time)
        .with_protocol_versions(&[&TLS13])
        .map_err(|_| TransportError::Rejected)?
        .with_no_client_auth()
        .with_single_cert(
            vec![certificate.der().clone()],
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
        .map_err(|_| TransportError::Rejected)?;
    server.alpn_protocols = vec![ALPN.to_vec()];
    server.session_storage = Arc::new(NoServerSessionStorage {});
    server.send_tls13_tickets = 0;
    server.max_early_data_size = 0;
    server.send_half_rtt_data = false;
    let tls = TlsAcceptor::from(Arc::new(server));
    Ok((
        issuer.der().clone(),
        Server {
            tls,
            endpoint,
            valid_until,
        },
    ))
}

pub fn client(
    time: Arc<dyn TimeProvider>,
    root: CertificateDer<'static>,
) -> Result<ClientConfig, TransportError> {
    let mut roots = RootCertStore::empty();
    roots.add(root).map_err(|_| TransportError::Rejected)?;
    let mut client = ClientConfig::builder_with_details(Arc::new(default_provider()), time)
        .with_protocol_versions(&[&TLS13])
        .map_err(|_| TransportError::Rejected)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    client.alpn_protocols = vec![ALPN.to_vec()];
    client.resumption = Resumption::disabled();
    client.enable_early_data = false;
    Ok(client)
}

pub fn failure(error: io::Error) -> TransportError {
    match error.kind() {
        io::ErrorKind::InvalidData | io::ErrorKind::InvalidInput => TransportError::Rejected,
        io::ErrorKind::TimedOut => TransportError::TimedOut,
        _ => TransportError::Unreachable,
    }
}

pub async fn connect<S: AsyncRead + AsyncWrite + Unpin>(
    config: &Arc<ClientConfig>,
    io: S,
    descriptor: &EndpointDescriptor,
    expected: &ContactEndpoint,
) -> Result<(TlsStream<S>, ChannelBinding), TransportError> {
    let name = ServerName::try_from(SERVICE).expect("fixed test service name");
    let tls = TlsConnector::from(config.clone())
        .connect(name, io)
        .await
        .map_err(failure)?;
    let leaf = tls
        .get_ref()
        .1
        .peer_certificates()
        .and_then(|chain| chain.first())
        .ok_or(TransportError::Rejected)?;
    let actual = endpoint(descriptor.clone(), leaf)?;
    if &actual != expected {
        return Err(TransportError::Rejected);
    }
    bind(tls.into(), actual)
}

impl Server {
    pub async fn accept<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        io: S,
    ) -> Result<(TlsStream<S>, ChannelBinding), TransportError> {
        let tls = self.tls.accept(io).await.map_err(failure)?;
        if tls.get_ref().1.server_name() != Some(SERVICE) {
            return Err(TransportError::Rejected);
        }
        bind(tls.into(), self.endpoint.clone())
    }
}

fn bind<S>(
    io: TlsStream<S>,
    endpoint: ContactEndpoint,
) -> Result<(TlsStream<S>, ChannelBinding), TransportError> {
    let state = io.get_ref().1;
    if state.protocol_version() != Some(ProtocolVersion::TLSv1_3)
        || state.handshake_kind() != Some(HandshakeKind::Full)
        || state.alpn_protocol() != Some(ALPN)
    {
        return Err(TransportError::Rejected);
    }
    // RFC 9266: derive locally on each completed handshake. No exporter
    // value, key or contact is a field in the authentication exchange.
    let binding = match &io {
        TlsStream::Client(s) => s
            .get_ref()
            .1
            .export_keying_material([0; 32], EXPORTER, Some(&[])),
        TlsStream::Server(s) => s
            .get_ref()
            .1
            .export_keying_material([0; 32], EXPORTER, Some(&[])),
    }
    .map_err(|_| TransportError::Rejected)?;
    Ok((
        io,
        ChannelBinding {
            endpoint,
            connection: Bytes::copy_from_slice(&binding),
            disconnected: CancellationToken::new(),
        },
    ))
}
