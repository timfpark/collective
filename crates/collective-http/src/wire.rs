//! HTTP/1.1 mapping for bounded peer calls.
//!
//! Send `POST /v1/request HTTP/1.1` with CRLF lines, one `Host`, one
//! `Content-Type: application/octet-stream` and one decimal `Content-Length`.
//! The length covers `u8(operation length) || operation bytes || payload`.
//! For example, `b"\x0dv1.object.get"` precedes the host's object request.
//! Operation bytes are the exact canonical ASCII bytes of an [`OperationId`],
//! not another numeric registry. The payload is the host's unmodified binary
//! request (at most [`DEFAULT_MAX_REQUEST_BYTES`], excluding the prefix).
//! Only [`REQUEST_OPERATIONS`] are routed. There is no stream, file or local
//! control route. In particular `v1.shard.objects.get` is stream-only.
//!
//! The entire head must fit in [`MAX_HEADER_BYTES`] and [`MAX_HEADERS`].
//! No transfer/content coding, trailers, upgrades, `Expect` or pipelining.
//! Keep both halves open until the response arrives. Requests are sequential;
//! stop reusing the connection on `Connection: close` or any error.
//!
//! Responses have an exact `Content-Length`. `200` carries only the handler's
//! raw octets (up to [`collective_transport::DEFAULT_MAX_RESPONSE_BYTES`]),
//! never an operation prefix or an extra object envelope. Clients must enforce
//! their own response cap while reading and check the exact length.
//!
//! Errors have empty bodies. Malformed framing (`400`), unsupported routes
//! or operations (`403`), wrong method (`405`), missing length (`411`),
//! oversized payload (`413`), unsupported representation (`415`), expectations
//! (`417`) and excess headers (`431`) all reject before dispatch. A timeout
//! waiting for input sends `408`; a handler timeout sends `504`. See
//! [`classify_status`] for the caller's interpretation.

use collective_transport::{Bytes, DEFAULT_MAX_REQUEST_BYTES, OperationId, TransportError};
use http::{StatusCode, uri::Authority};

/// The only supported request target, with no query or path parameters.
pub const REQUEST_PATH: &str = "/v1/request";
/// Media type of both binary frames and raw replies.
pub const MEDIA_TYPE: &str = "application/octet-stream";
/// Includes the request line and terminating blank line.
pub const MAX_HEADER_BYTES: usize = 8192;
/// Maximum number of HTTP header fields per request.
pub const MAX_HEADERS: usize = 32;

/// Explicit HTTP exposure policy. The handler can further restrict admission.
pub const REQUEST_OPERATIONS: &[OperationId] = &[
    OperationId::from_static("v1.object.get"),
    OperationId::from_static("v1.object.has"),
    OperationId::from_static("v1.roots.list"),
    OperationId::from_static("v1.roots.announce"),
    OperationId::from_static("v1.collection.policies.get"),
    OperationId::from_static("v1.collection.head.get"),
    OperationId::from_static("v1.collection.equivocation.get"),
    OperationId::from_static("v1.collection.governance_conflict.get"),
    OperationId::from_static("v1.shard.has"),
    OperationId::from_static("v1.shards.list"),
    OperationId::from_static("v1.shards.announce"),
    OperationId::from_static("v1.shard.descriptor.get"),
    OperationId::from_static("v1.shard.manifest_page.get"),
    OperationId::from_static("v1.recovery.record"),
    OperationId::from_static("v1.recovery.fragment"),
];

/// Encode a bounded POST body, rejecting unsupported calls before allocation.
pub fn encode_request_body(op: &OperationId, payload: &[u8]) -> Result<Bytes, TransportError> {
    if !REQUEST_OPERATIONS.contains(op) || payload.len() > DEFAULT_MAX_REQUEST_BYTES {
        return Err(TransportError::Rejected);
    }
    let name = op.as_str().as_bytes();
    let mut body = Vec::with_capacity(1 + name.len() + payload.len());
    body.push(u8::try_from(name.len()).map_err(|_| TransportError::Rejected)?);
    body.extend_from_slice(name);
    body.extend_from_slice(payload);
    Ok(body.into())
}

pub(crate) fn decode_operation(name: &[u8]) -> Result<OperationId, StatusCode> {
    REQUEST_OPERATIONS
        .iter()
        .find(|op| name == op.as_str().as_bytes())
        .cloned()
        .ok_or(StatusCode::FORBIDDEN)
}

pub(crate) struct RequestHead {
    length: usize,
    pub close: bool,
}

impl RequestHead {
    /// Check the exact payload bound as soon as the first body byte arrives.
    pub fn body_lengths(&self, prefix: u8) -> Result<(usize, usize), StatusCode> {
        let name = usize::from(prefix);
        if !(1..=OperationId::MAX_LEN).contains(&name) || name >= self.length {
            return Err(StatusCode::BAD_REQUEST);
        }
        let payload = self.length - 1 - name;
        if payload > DEFAULT_MAX_REQUEST_BYTES {
            return Err(StatusCode::PAYLOAD_TOO_LARGE);
        }
        Ok((name, payload))
    }
}

pub(crate) fn parse_head(bytes: &[u8]) -> Result<RequestHead, StatusCode> {
    let mut fields = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut request = httparse::Request::new(&mut fields);
    match request.parse(bytes) {
        Ok(httparse::Status::Complete(n)) if n == bytes.len() && request.version == Some(1) => {}
        Err(httparse::Error::TooManyHeaders) => {
            return Err(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE);
        }
        _ => return Err(StatusCode::BAD_REQUEST),
    }
    if request.method != Some("POST") {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    if request.path != Some(REQUEST_PATH) {
        return Err(StatusCode::FORBIDDEN);
    }

    let (mut host, mut length, mut media_type, mut connection) = (None, None, None, None);
    for field in request.headers {
        let slot = match field.name.to_ascii_lowercase().as_str() {
            "host" => &mut host,
            "content-length" => &mut length,
            "content-type" => &mut media_type,
            "connection" => &mut connection,
            "content-encoding" => return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE),
            "expect" => return Err(StatusCode::EXPECTATION_FAILED),
            "transfer-encoding" | "trailer" | "upgrade" => return Err(StatusCode::BAD_REQUEST),
            _ => continue,
        };
        if slot.replace(field.value).is_some() {
            return Err(StatusCode::BAD_REQUEST);
        }
    }
    let authority = Authority::try_from(host.ok_or(StatusCode::BAD_REQUEST)?)
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    if authority.host().is_empty() || authority.as_str().contains('@') {
        return Err(StatusCode::BAD_REQUEST);
    }
    let close = match connection {
        None => false,
        Some(value) if value.eq_ignore_ascii_case(b"close") => true,
        Some(value) if value.eq_ignore_ascii_case(b"keep-alive") => false,
        Some(_) => return Err(StatusCode::BAD_REQUEST),
    };
    if !media_type.is_some_and(|value| value.eq_ignore_ascii_case(MEDIA_TYPE.as_bytes())) {
        return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    let digits = length.ok_or(StatusCode::LENGTH_REQUIRED)?;
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let length = str::from_utf8(digits)
        .map_err(|_| StatusCode::BAD_REQUEST)?
        .parse::<usize>()
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    if length < 2 {
        return Err(StatusCode::BAD_REQUEST);
    }
    if length > 1 + OperationId::MAX_LEN + DEFAULT_MAX_REQUEST_BYTES {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    Ok(RequestHead { length, close })
}

/// Classify a final HTTP status for the caller (ADR 0006).
///
/// `404` means a resource was not held, never an unknown route. `408`/`504`
/// are timeouts, `429`/`503` indicate overload, and other `4xx` reject the
/// request. Only `200` succeeds. Unexpected statuses (including `500` for a
/// malformed or oversized handler reply) are protocol failures. Cancellation
/// and connection loss are local observations, not peer assertions: a handler
/// unable to serve for either reason sends `503`.
pub fn classify_status(status: StatusCode) -> Result<(), TransportError> {
    match status {
        StatusCode::OK => Ok(()),
        StatusCode::NOT_FOUND => Err(TransportError::NotFound),
        StatusCode::REQUEST_TIMEOUT | StatusCode::GATEWAY_TIMEOUT => Err(TransportError::TimedOut),
        StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE => {
            Err(TransportError::Overloaded)
        }
        _ if status.is_client_error() => Err(TransportError::Rejected),
        _ => Err(TransportError::MalformedResponse),
    }
}

pub(crate) fn handler_status(error: TransportError) -> StatusCode {
    match error {
        TransportError::NotFound => StatusCode::NOT_FOUND,
        TransportError::TimedOut => StatusCode::GATEWAY_TIMEOUT,
        TransportError::Overloaded => StatusCode::TOO_MANY_REQUESTS,
        TransportError::Rejected => StatusCode::FORBIDDEN,
        TransportError::Cancelled | TransportError::Unreachable => StatusCode::SERVICE_UNAVAILABLE,
        TransportError::MalformedResponse => StatusCode::INTERNAL_SERVER_ERROR,
    }
}

pub(crate) fn response_head(status: StatusCode, length: usize, close: bool) -> String {
    let connection = if close { "close" } else { "keep-alive" };
    let allow = if status == StatusCode::METHOD_NOT_ALLOWED {
        "Allow: POST\r\n"
    } else {
        ""
    };
    format!(
        "HTTP/1.1 {status}\r\n{allow}Content-Type: {MEDIA_TYPE}\r\n\
         Content-Length: {length}\r\nConnection: {connection}\r\n\r\n"
    )
}
