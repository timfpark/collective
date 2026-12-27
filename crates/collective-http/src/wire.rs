//! HTTP/1.1 mapping for bounded peer calls.
//!
//! Send `POST /v1/request HTTP/1.1` with CRLF lines, one `Host`, one
//! `Content-Type: application/octet-stream` and one decimal `Content-Length`.
//! The length covers `u8(operation length) || operation bytes || payload`.
//! For example, `b"\x0dv1.object.get"` precedes the host's object request.
//! Operation bytes are the exact canonical ASCII bytes of an [`OperationId`],
//! not another numeric registry. The payload is the host's unmodified binary
//! request (at most [`DEFAULT_MAX_REQUEST_BYTES`], excluding the prefix).
//! Only [`REQUEST_OPERATIONS`] are routed here. With bulk enabled, a separate
//! `POST /v1/stream` uses the same request framing but accepts only
//! [`STREAM_OPERATIONS`]. Neither route exposes files or local control.
//!
//! The entire head must fit in [`MAX_HEADER_BYTES`] and [`MAX_HEADERS`].
//! No transfer/content coding, trailers, upgrades, `Expect` or pipelining.
//! Keep both halves open until the response arrives. Requests are sequential;
//! stop reusing the connection on `Connection: close` or any error.
//!
//! For `/v1/request` the server sends an exact `Content-Length`. `200` carries
//! only the handler's raw octets (up to [`collective_transport::DEFAULT_MAX_RESPONSE_BYTES`]),
//! never an operation prefix or an extra object envelope. The client checks
//! the length and enforces its own cap while reading. Without a length it
//! accepts only `Connection: close`, reads to EOF under the same cap and
//! deadline, and never reuses that stream. See [`bulk`] for the distinct
//! `/v1/stream` success response and mandatory end marker.
//!
//! HTTP errors have empty bodies. Malformed framing (`400`), unsupported routes
//! or operations (`403`), wrong method (`405`), missing length (`411`),
//! oversized payload (`413`), unsupported representation (`415`), expectations
//! (`417`) and excess headers (`431`) all reject before dispatch. A timeout
//! waiting for input sends `408`; a handler timeout sends `504`. See
//! [`classify_status`] for the caller's interpretation.

use std::io;

use collective_transport::{Bytes, DEFAULT_MAX_REQUEST_BYTES, OperationId, TransportError};
use futures_util::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};
use http::{StatusCode, uri::Authority};

pub mod bulk;

/// Ordinary request target, with no query or path parameters.
pub const REQUEST_PATH: &str = "/v1/request";
/// Opt-in bulk target, with no query or path parameters.
pub const STREAM_PATH: &str = "/v1/stream";
/// Media type of both binary frames and raw replies.
pub const MEDIA_TYPE: &str = "application/octet-stream";
/// Includes the request or status line and terminating blank line.
pub const MAX_HEADER_BYTES: usize = 8192;
/// Maximum number of HTTP header fields per message.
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

/// Stream-only exposure policy, never added to [`REQUEST_OPERATIONS`].
pub const STREAM_OPERATIONS: &[OperationId] = &[OperationId::from_static("v1.shard.objects.get")];

/// Encode a bounded POST body, rejecting unsupported calls before allocation.
pub fn encode_request_body(op: &OperationId, payload: &[u8]) -> Result<Bytes, TransportError> {
    Route::Request.encode_body(op, payload)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Route {
    Request,
    Stream,
}

impl Route {
    fn operations(self) -> &'static [OperationId] {
        match self {
            Self::Request => REQUEST_OPERATIONS,
            Self::Stream => STREAM_OPERATIONS,
        }
    }

    pub fn encode_body(self, op: &OperationId, payload: &[u8]) -> Result<Bytes, TransportError> {
        if !self.operations().contains(op) || payload.len() > DEFAULT_MAX_REQUEST_BYTES {
            return Err(TransportError::Rejected);
        }
        let name = op.as_str().as_bytes();
        let mut body = Vec::with_capacity(1 + name.len() + payload.len());
        body.push(u8::try_from(name.len()).map_err(|_| TransportError::Rejected)?);
        body.extend_from_slice(name);
        body.extend_from_slice(payload);
        Ok(body.into())
    }

    pub fn decode_operation(self, name: &[u8]) -> Result<OperationId, StatusCode> {
        self.operations()
            .iter()
            .find(|op| name == op.as_str().as_bytes())
            .cloned()
            .ok_or(StatusCode::FORBIDDEN)
    }

    pub fn request_head(self, length: usize) -> String {
        let (path, connection) = match self {
            Self::Request => (REQUEST_PATH, "keep-alive"),
            Self::Stream => (STREAM_PATH, "close"),
        };
        // Neither the opaque dialer address nor the logical peer ID is an authority.
        format!(
            "POST {path} HTTP/1.1\r\nHost: peer\r\nContent-Type: {MEDIA_TYPE}\r\n\
             Content-Length: {length}\r\nConnection: {connection}\r\n\r\n"
        )
    }
}

pub(crate) enum HeadError {
    Io(io::Error),
    Truncated,
    Invalid(StatusCode),
}

/// Limit the reader itself: even an unterminated first line is bounded.
pub(crate) async fn read_head(
    input: &mut (impl AsyncBufRead + Unpin),
) -> Result<Option<Vec<u8>>, HeadError> {
    let mut limited = input.take(MAX_HEADER_BYTES as u64);
    let mut bytes = Vec::new();
    loop {
        let n = limited
            .read_until(b'\n', &mut bytes)
            .await
            .map_err(HeadError::Io)?;
        if n == 0 {
            return if bytes.is_empty() {
                Ok(None)
            } else {
                Err(HeadError::Truncated)
            };
        }
        if n == 2 && bytes.ends_with(b"\r\n") {
            return Ok(Some(bytes));
        }
        if bytes.len() == MAX_HEADER_BYTES {
            return Err(HeadError::Invalid(
                StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE,
            ));
        }
        if !bytes.ends_with(b"\r\n") {
            return Err(HeadError::Invalid(StatusCode::BAD_REQUEST));
        }
    }
}

pub(crate) struct RequestHead {
    length: usize,
    pub close: bool,
    pub route: Route,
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

pub(crate) fn parse_request_head(
    bytes: &[u8],
    allow_bulk: bool,
) -> Result<RequestHead, StatusCode> {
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
    let route = match request.path {
        Some(REQUEST_PATH) => Route::Request,
        Some(STREAM_PATH) if allow_bulk => Route::Stream,
        _ => return Err(StatusCode::FORBIDDEN),
    };

    let headers = Headers::parse(request.headers)?;
    let authority = Authority::try_from(headers.host.ok_or(StatusCode::BAD_REQUEST)?)
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    if authority.host().is_empty() || authority.as_str().contains('@') {
        return Err(StatusCode::BAD_REQUEST);
    }
    let close = headers.close()?;
    headers.check_media_type(MEDIA_TYPE)?;
    let length = headers.length()?.ok_or(StatusCode::LENGTH_REQUIRED)?;
    if length < 2 {
        return Err(StatusCode::BAD_REQUEST);
    }
    if length > 1 + OperationId::MAX_LEN + DEFAULT_MAX_REQUEST_BYTES {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    Ok(RequestHead {
        length,
        close,
        route,
    })
}

pub(crate) struct ResponseHead {
    pub status: StatusCode,
    pub length: Option<usize>,
    pub close: bool,
}

pub(crate) fn parse_response_head(
    bytes: &[u8],
    route: Route,
) -> Result<ResponseHead, TransportError> {
    use TransportError::MalformedResponse;

    let mut fields = [httparse::EMPTY_HEADER; MAX_HEADERS];
    let mut response = httparse::Response::new(&mut fields);
    match response.parse(bytes) {
        Ok(httparse::Status::Complete(n)) if n == bytes.len() && response.version == Some(1) => {}
        _ => return Err(MalformedResponse),
    }
    let status = StatusCode::from_u16(response.code.ok_or(MalformedResponse)?)
        .map_err(|_| MalformedResponse)?;
    let headers = Headers::parse(response.headers).map_err(|_| MalformedResponse)?;
    let close = headers.close().map_err(|_| MalformedResponse)?;
    let length = headers.length().map_err(|_| MalformedResponse)?;
    let streaming = route == Route::Stream && status == StatusCode::OK;
    if status == StatusCode::OK || headers.media_type.is_some() {
        let media = if streaming {
            bulk::MEDIA_TYPE
        } else {
            MEDIA_TYPE
        };
        headers
            .check_media_type(media)
            .map_err(|_| MalformedResponse)?;
    }
    if (length.is_none() && !close) || (streaming && length.is_some()) {
        return Err(MalformedResponse);
    }
    Ok(ResponseHead {
        status,
        length,
        close,
    })
}

#[derive(Default)]
struct Headers<'a> {
    host: Option<&'a [u8]>,
    length: Option<&'a [u8]>,
    media_type: Option<&'a [u8]>,
    connection: Option<&'a [u8]>,
}

impl<'a> Headers<'a> {
    fn parse(fields: &[httparse::Header<'a>]) -> Result<Self, StatusCode> {
        let mut headers = Self::default();
        for field in fields {
            let slot = match field.name.to_ascii_lowercase().as_str() {
                "host" => &mut headers.host,
                "content-length" => &mut headers.length,
                "content-type" => &mut headers.media_type,
                "connection" => &mut headers.connection,
                "content-encoding" => return Err(StatusCode::UNSUPPORTED_MEDIA_TYPE),
                "expect" => return Err(StatusCode::EXPECTATION_FAILED),
                "transfer-encoding" | "trailer" | "upgrade" => return Err(StatusCode::BAD_REQUEST),
                _ => continue,
            };
            if slot.replace(field.value).is_some() {
                return Err(StatusCode::BAD_REQUEST);
            }
        }
        Ok(headers)
    }

    fn close(&self) -> Result<bool, StatusCode> {
        match self.connection {
            None => Ok(false),
            Some(value) if value.eq_ignore_ascii_case(b"close") => Ok(true),
            Some(value) if value.eq_ignore_ascii_case(b"keep-alive") => Ok(false),
            Some(_) => Err(StatusCode::BAD_REQUEST),
        }
    }

    fn check_media_type(&self, expected: &str) -> Result<(), StatusCode> {
        if self
            .media_type
            .is_some_and(|value| value.eq_ignore_ascii_case(expected.as_bytes()))
        {
            Ok(())
        } else {
            Err(StatusCode::UNSUPPORTED_MEDIA_TYPE)
        }
    }

    fn length(&self) -> Result<Option<usize>, StatusCode> {
        let Some(digits) = self.length else {
            return Ok(None);
        };
        if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
            return Err(StatusCode::BAD_REQUEST);
        }
        str::from_utf8(digits)
            .map_err(|_| StatusCode::BAD_REQUEST)?
            .parse::<usize>()
            .map(Some)
            .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)
    }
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
