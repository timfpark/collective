//! Self-contained RFC 8259 JSON parser and canonical sorted-key UTF-8 JSON
//! serializer for `collective-sim-cli` (ADR 0008).
//!
//! Uses strictly `BTreeMap` for JSON objects so every emitted document has
//! deterministic sorted keys across processes and platforms, and preserves
//! exact `u64`/`i64` integer values without passing raw nanosecond or byte
//! counters through floating-point conversions.

use std::collections::BTreeMap;
use std::fmt::{self, Write as _};

const MAX_JSON_DEPTH: usize = 128;

/// Error returned when parsing or serializing JSON.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JsonError {
    pub message: String,
}

impl JsonError {
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl fmt::Display for JsonError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for JsonError {}

/// Numeric JSON value preserving exact 64-bit and 128-bit unsigned integers
/// alongside signed integers and finite floats (retaining the original RFC 8259
/// decimal text when parsed from JSON so downstream threshold evaluators can
/// perform exact decimal arithmetic without binary floating-point drift).
#[derive(Clone, Debug)]
pub enum JsonNumber {
    Uint(u64),
    Uint128(u128),
    Int(i64),
    Float { value: f64, raw: Option<String> },
}

impl PartialEq for JsonNumber {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Uint(a), Self::Uint(b)) => a == b,
            (Self::Uint128(a), Self::Uint128(b)) => a == b,
            (Self::Int(a), Self::Int(b)) => a == b,
            (Self::Float { value: a, .. }, Self::Float { value: b, .. }) => a == b,
            _ => false,
        }
    }
}

impl JsonNumber {
    #[must_use]
    pub fn as_u64(&self) -> Option<u64> {
        match *self {
            Self::Uint(v) => Some(v),
            Self::Uint128(v) => u64::try_from(v).ok(),
            Self::Int(v) => u64::try_from(v).ok(),
            Self::Float { .. } => None,
        }
    }

    #[must_use]
    pub fn as_u128(&self) -> Option<u128> {
        match *self {
            Self::Uint(v) => Some(u128::from(v)),
            Self::Uint128(v) => Some(v),
            Self::Int(v) => u128::try_from(v).ok(),
            Self::Float { .. } => None,
        }
    }

    #[must_use]
    pub const fn as_f64(&self) -> f64 {
        match *self {
            Self::Uint(v) => v as f64,
            Self::Uint128(v) => v as f64,
            Self::Int(v) => v as f64,
            Self::Float { value, .. } => value,
        }
    }

    /// Return the exact decimal string representation of this JSON number.
    ///
    /// For numbers parsed from JSON text, preserves the exact RFC 8259 decimal
    /// literal; for integers or programmatically constructed floats, emits the
    /// exact integer or shortest round-trip decimal representation.
    #[must_use]
    pub fn to_decimal_string(&self) -> String {
        match self {
            Self::Uint(v) => v.to_string(),
            Self::Uint128(v) => v.to_string(),
            Self::Int(v) => v.to_string(),
            Self::Float { value, raw } => {
                if let Some(s) = raw {
                    s.clone()
                } else {
                    format!("{value:e}")
                }
            }
        }
    }

    fn write_canonical(&self, out: &mut String) -> Result<(), JsonError> {
        match *self {
            Self::Uint(v) => {
                let _ = write!(out, "{v}");
            }
            Self::Uint128(v) => {
                let _ = write!(out, "{v}");
            }
            Self::Int(v) => {
                let _ = write!(out, "{v}");
            }
            Self::Float { value: raw, .. } => {
                if !raw.is_finite() {
                    return Err(JsonError::new(
                        "cannot serialize non-finite floating-point number to JSON",
                    ));
                }
                let v = if raw == 0.0 { 0.0 } else { raw };
                let s = format!("{v}");
                out.push_str(&s);
                if !s.contains('.') && !s.contains('e') && !s.contains('E') {
                    out.push_str(".0");
                }
            }
        }
        Ok(())
    }
}

/// Ordered JSON value tree with canonical sorted-key `BTreeMap` objects.
#[derive(Clone, Debug, PartialEq)]
pub enum JsonValue {
    Null,
    Bool(bool),
    Number(JsonNumber),
    String(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

impl JsonValue {
    #[must_use]
    pub const fn uint(v: u64) -> Self {
        Self::Number(JsonNumber::Uint(v))
    }

    #[must_use]
    pub fn uint128(v: u128) -> Self {
        match u64::try_from(v) {
            Ok(small) => Self::Number(JsonNumber::Uint(small)),
            Err(_) => Self::Number(JsonNumber::Uint128(v)),
        }
    }

    #[must_use]
    pub fn float(v: f64) -> Self {
        Self::Number(JsonNumber::Float {
            value: v,
            raw: None,
        })
    }

    #[must_use]
    pub fn opt_uint(v: Option<u64>) -> Self {
        match v {
            Some(n) => Self::uint(n),
            None => Self::Null,
        }
    }

    #[must_use]
    pub fn opt_float(v: Option<f64>) -> Self {
        match v {
            Some(n) => Self::float(n),
            None => Self::Null,
        }
    }

    #[must_use]
    pub fn string(s: impl Into<String>) -> Self {
        Self::String(s.into())
    }

    #[must_use]
    pub const fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    #[must_use]
    pub const fn as_bool(&self) -> Option<bool> {
        match *self {
            Self::Bool(b) => Some(b),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Number(n) => n.as_u64(),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_u128(&self) -> Option<u128> {
        match self {
            Self::Number(n) => n.as_u128(),
            _ => None,
        }
    }

    #[must_use]
    pub const fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Number(n) => Some(n.as_f64()),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_decimal_str(&self) -> Option<String> {
        match self {
            Self::Number(n) => Some(n.to_decimal_string()),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_usize(&self) -> Option<usize> {
        self.as_u64().and_then(|v| usize::try_from(v).ok())
    }

    #[must_use]
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_array(&self) -> Option<&[JsonValue]> {
        match self {
            Self::Array(arr) => Some(arr.as_slice()),
            _ => None,
        }
    }

    #[must_use]
    pub fn as_object(&self) -> Option<&BTreeMap<String, JsonValue>> {
        match self {
            Self::Object(obj) => Some(obj),
            _ => None,
        }
    }

    #[must_use]
    pub const fn type_name(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Bool(_) => "boolean",
            Self::Number(_) => "number",
            Self::String(_) => "string",
            Self::Array(_) => "array",
            Self::Object(_) => "object",
        }
    }

    /// Parse a UTF-8 RFC 8259 JSON document, rejecting duplicate object keys
    /// and trailing tokens.
    pub fn parse(input: &str) -> Result<Self, JsonError> {
        let mut parser = Parser::new(input);
        let value = parser.parse_value(0)?;
        parser.skip_ws();
        if !parser.is_eof() {
            return Err(parser.error("unexpected trailing characters after JSON value"));
        }
        Ok(value)
    }

    /// Serialize this value as deterministic canonical sorted-key UTF-8 JSON
    /// with 2-space indentation and a trailing newline (for clean Git diffs
    /// per ADR 0008).
    pub fn to_canonical_pretty(&self) -> Result<String, JsonError> {
        let mut out = String::new();
        self.write_pretty(&mut out, 0)?;
        out.push('\n');
        Ok(out)
    }

    /// Serialize this value as compact canonical sorted-key UTF-8 JSON.
    #[cfg(test)]
    pub fn to_canonical_compact(&self) -> Result<String, JsonError> {
        let mut out = String::new();
        self.write_compact(&mut out)?;
        Ok(out)
    }

    fn write_pretty(&self, out: &mut String, indent: usize) -> Result<(), JsonError> {
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(true) => out.push_str("true"),
            Self::Bool(false) => out.push_str("false"),
            Self::Number(n) => n.write_canonical(out)?,
            Self::String(s) => write_escaped_string(s, out),
            Self::Array(items) => {
                if items.is_empty() {
                    out.push_str("[]");
                    return Ok(());
                }
                let inline = items.iter().all(Self::is_scalar) && items.len() <= 16;
                if inline {
                    out.push('[');
                    for (idx, item) in items.iter().enumerate() {
                        if idx > 0 {
                            out.push_str(", ");
                        }
                        item.write_pretty(out, indent)?;
                    }
                    out.push(']');
                } else {
                    out.push_str("[\n");
                    let child_indent = indent + 2;
                    for (idx, item) in items.iter().enumerate() {
                        if idx > 0 {
                            out.push_str(",\n");
                        }
                        push_indent(out, child_indent);
                        item.write_pretty(out, child_indent)?;
                    }
                    out.push('\n');
                    push_indent(out, indent);
                    out.push(']');
                }
            }
            Self::Object(map) => {
                if map.is_empty() {
                    out.push_str("{}");
                    return Ok(());
                }
                out.push_str("{\n");
                let child_indent = indent + 2;
                for (idx, (key, value)) in map.iter().enumerate() {
                    if idx > 0 {
                        out.push_str(",\n");
                    }
                    push_indent(out, child_indent);
                    write_escaped_string(key, out);
                    out.push_str(": ");
                    value.write_pretty(out, child_indent)?;
                }
                out.push('\n');
                push_indent(out, indent);
                out.push('}');
            }
        }
        Ok(())
    }

    #[cfg(test)]
    fn write_compact(&self, out: &mut String) -> Result<(), JsonError> {
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(true) => out.push_str("true"),
            Self::Bool(false) => out.push_str("false"),
            Self::Number(n) => n.write_canonical(out)?,
            Self::String(s) => write_escaped_string(s, out),
            Self::Array(items) => {
                out.push('[');
                for (idx, item) in items.iter().enumerate() {
                    if idx > 0 {
                        out.push(',');
                    }
                    item.write_compact(out)?;
                }
                out.push(']');
            }
            Self::Object(map) => {
                out.push('{');
                for (idx, (key, value)) in map.iter().enumerate() {
                    if idx > 0 {
                        out.push(',');
                    }
                    write_escaped_string(key, out);
                    out.push(':');
                    value.write_compact(out)?;
                }
                out.push('}');
            }
        }
        Ok(())
    }

    const fn is_scalar(&self) -> bool {
        matches!(
            self,
            Self::Null | Self::Bool(_) | Self::Number(_) | Self::String(_)
        )
    }
}

fn push_indent(out: &mut String, spaces: usize) {
    for _ in 0..spaces {
        out.push(' ');
    }
}

fn write_escaped_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

struct Parser<'a> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    const fn new(src: &'a str) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
        }
    }

    const fn is_eof(&self) -> bool {
        self.pos >= self.bytes.len()
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if matches!(b, b' ' | b'\t' | b'\r' | b'\n') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn line_col(&self) -> (usize, usize) {
        let mut end = self.pos.min(self.src.len());
        while end > 0 && !self.src.is_char_boundary(end) {
            end -= 1;
        }
        let prefix = &self.src[..end];
        let mut line = 1usize;
        let mut col = 1usize;
        for ch in prefix.chars() {
            if ch == '\n' {
                line += 1;
                col = 1;
            } else {
                col += 1;
            }
        }
        (line, col)
    }

    fn error(&self, msg: impl fmt::Display) -> JsonError {
        let (line, col) = self.line_col();
        JsonError::new(format!(
            "JSON parse error at line {line}, column {col}: {msg}"
        ))
    }

    fn parse_value(&mut self, depth: usize) -> Result<JsonValue, JsonError> {
        if depth > MAX_JSON_DEPTH {
            return Err(self.error("maximum JSON nesting depth exceeded"));
        }
        self.skip_ws();
        let Some(b) = self.peek() else {
            return Err(self.error("unexpected end of input"));
        };
        match b {
            b'n' => self.parse_literal("null", JsonValue::Null),
            b't' => self.parse_literal("true", JsonValue::Bool(true)),
            b'f' => self.parse_literal("false", JsonValue::Bool(false)),
            b'"' => self.parse_string().map(JsonValue::String),
            b'[' => self.parse_array(depth + 1),
            b'{' => self.parse_object(depth + 1),
            b'-' | b'0'..=b'9' => self.parse_number().map(JsonValue::Number),
            other => Err(self.error(format!("unexpected byte 0x{other:02x}"))),
        }
    }

    fn parse_literal(&mut self, expected: &str, value: JsonValue) -> Result<JsonValue, JsonError> {
        if self.bytes[self.pos..].starts_with(expected.as_bytes()) {
            self.pos += expected.len();
            Ok(value)
        } else {
            Err(self.error(format!("expected literal '{expected}'")))
        }
    }

    fn parse_string(&mut self) -> Result<String, JsonError> {
        if self.peek() != Some(b'"') {
            return Err(self.error("expected '\"'"));
        }
        self.pos += 1;
        let mut out = String::new();
        while let Some(b) = self.peek() {
            match b {
                b'"' => {
                    self.pos += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.pos += 1;
                    let esc = self
                        .peek()
                        .ok_or_else(|| self.error("unterminated string escape"))?;
                    match esc {
                        b'"' => {
                            self.pos += 1;
                            out.push('"');
                        }
                        b'\\' => {
                            self.pos += 1;
                            out.push('\\');
                        }
                        b'/' => {
                            self.pos += 1;
                            out.push('/');
                        }
                        b'b' => {
                            self.pos += 1;
                            out.push('\u{0008}');
                        }
                        b'f' => {
                            self.pos += 1;
                            out.push('\u{000C}');
                        }
                        b'n' => {
                            self.pos += 1;
                            out.push('\n');
                        }
                        b'r' => {
                            self.pos += 1;
                            out.push('\r');
                        }
                        b't' => {
                            self.pos += 1;
                            out.push('\t');
                        }
                        b'u' => {
                            self.pos += 1;
                            let code = self.parse_hex4()?;
                            if (0xD800..=0xDBFF).contains(&code) {
                                // High surrogate: must be followed by `\u` + low surrogate.
                                if !self.bytes[self.pos..].starts_with(b"\\u") {
                                    return Err(self.error("unpaired UTF-16 high surrogate"));
                                }
                                self.pos += 2;
                                let low = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&low) {
                                    return Err(self.error("invalid UTF-16 low surrogate"));
                                }
                                let scalar = 0x10000
                                    + (((u32::from(code) - 0xD800) << 10)
                                        | (u32::from(low) - 0xDC00));
                                let ch = char::from_u32(scalar)
                                    .ok_or_else(|| self.error("invalid Unicode scalar"))?;
                                out.push(ch);
                            } else if (0xDC00..=0xDFFF).contains(&code) {
                                return Err(self.error("unpaired UTF-16 low surrogate"));
                            } else {
                                let ch = char::from_u32(u32::from(code))
                                    .ok_or_else(|| self.error("invalid Unicode scalar"))?;
                                out.push(ch);
                            }
                        }
                        other => {
                            return Err(self.error(format!("invalid escape '\\x{other:02x}'")));
                        }
                    }
                }
                c if c < 0x20 => {
                    return Err(self.error("unescaped control character in JSON string"));
                }
                _ => {
                    let ch = self.src[self.pos..]
                        .chars()
                        .next()
                        .ok_or_else(|| self.error("unterminated string"))?;
                    out.push(ch);
                    self.pos += ch.len_utf8();
                }
            }
        }
        Err(self.error("unterminated JSON string"))
    }

    fn parse_hex4(&mut self) -> Result<u16, JsonError> {
        let Some(end) = self.pos.checked_add(4) else {
            return Err(self.error("truncated \\uXXXX unicode escape"));
        };
        let Some(raw) = self.bytes.get(self.pos..end) else {
            return Err(self.error("truncated \\uXXXX unicode escape"));
        };
        let mut val = 0u16;
        for &byte in raw {
            let digit = match byte {
                b'0'..=b'9' => u16::from(byte - b'0'),
                b'a'..=b'f' => u16::from(byte - b'a' + 10),
                b'A'..=b'F' => u16::from(byte - b'A' + 10),
                _ => {
                    return Err(self.error("invalid hex digits in \\uXXXX unicode escape"));
                }
            };
            val = (val << 4) | digit;
        }
        self.pos = end;
        Ok(val)
    }

    fn parse_number(&mut self) -> Result<JsonNumber, JsonError> {
        let start = self.pos;
        let negative = if self.peek() == Some(b'-') {
            self.pos += 1;
            true
        } else {
            false
        };

        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(self.error("leading zeros are not allowed in JSON numbers"));
                }
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(self.error("expected digit in JSON number")),
        }

        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.error("expected digit after decimal point"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }

        if matches!(self.peek(), Some(b'e' | b'E')) {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(self.error("expected digit in exponent"));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }

        let token = &self.src[start..self.pos];
        if !is_float {
            if negative {
                if let Ok(v) = token.parse::<i64>() {
                    return Ok(JsonNumber::Int(v));
                }
            } else if let Ok(v) = token.parse::<u64>() {
                return Ok(JsonNumber::Uint(v));
            } else if let Ok(v) = token.parse::<u128>() {
                return Ok(JsonNumber::Uint128(v));
            }
        }

        let parsed = token
            .parse::<f64>()
            .map_err(|_| self.error(format!("invalid numeric literal '{token}'")))?;
        if !parsed.is_finite() {
            return Err(self.error(format!("number '{token}' overflows finite f64 range")));
        }
        Ok(JsonNumber::Float {
            value: parsed,
            raw: Some(token.to_owned()),
        })
    }

    fn parse_array(&mut self, depth: usize) -> Result<JsonValue, JsonError> {
        self.pos += 1; // '['
        self.skip_ws();
        let mut items = Vec::new();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            let value = self.parse_value(depth)?;
            items.push(value);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(JsonValue::Array(items));
                }
                _ => return Err(self.error("expected ',' or ']' in array")),
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<JsonValue, JsonError> {
        self.pos += 1; // '{'
        self.skip_ws();
        let mut map = BTreeMap::new();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonValue::Object(map));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(self.error("expected string key in object"));
            }
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(self.error("expected ':' after object key"));
            }
            self.pos += 1;
            let value = self.parse_value(depth)?;
            if map.insert(key.clone(), value).is_some() {
                return Err(self.error(format!("duplicate object key '{key}'")));
            }
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(JsonValue::Object(map));
                }
                _ => return Err(self.error("expected ',' or '}' in object")),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_json_sorts_keys_and_preserves_exact_u64() {
        let input = r#"{"z": 1, "a": 18446744073709551615, "m": {"b": true, "a": null}}"#;
        let parsed = JsonValue::parse(input).expect("valid JSON");
        assert_eq!(
            parsed
                .as_object()
                .unwrap()
                .get("a")
                .and_then(JsonValue::as_u64),
            Some(u64::MAX)
        );
        let compact = parsed.to_canonical_compact().expect("canonical compact");
        assert_eq!(
            compact,
            r#"{"a":18446744073709551615,"m":{"a":null,"b":true},"z":1}"#
        );
        let pretty = parsed.to_canonical_pretty().expect("canonical pretty");
        let reparsed = JsonValue::parse(&pretty).expect("pretty roundtrip");
        assert_eq!(parsed, reparsed);
    }

    #[test]
    fn canonical_json_preserves_exact_u128_byte_ns_integrals() {
        let large: u128 = 86_400_000_000_000u128 * 100_000_000u128; // > u64::MAX
        assert!(large > u128::from(u64::MAX));
        let mut obj = BTreeMap::new();
        obj.insert("big".to_owned(), JsonValue::uint128(large));
        obj.insert("small".to_owned(), JsonValue::uint128(42));
        let val = JsonValue::Object(obj);
        let serialized = val.to_canonical_pretty().expect("serialize u128");
        let reparsed = JsonValue::parse(&serialized).expect("reparse u128");
        assert_eq!(val, reparsed);
        let map = reparsed.as_object().unwrap();
        assert_eq!(map["big"].as_u128(), Some(large));
        assert_eq!(map["big"].as_u64(), None);
        assert_eq!(map["small"].as_u64(), Some(42));
        assert_eq!(map["small"].as_u128(), Some(42));
    }

    #[test]
    fn parses_escapes_and_surrogate_pairs() {
        let input = r#"{"emoji": "\uD83D\uDCDA", "escaped": "a\"b\\c\n\t"}"#;
        let parsed = JsonValue::parse(input).expect("valid escapes");
        let obj = parsed.as_object().unwrap();
        assert_eq!(obj.get("emoji").and_then(JsonValue::as_str), Some("📚"));
        assert_eq!(
            obj.get("escaped").and_then(JsonValue::as_str),
            Some("a\"b\\c\n\t")
        );
    }

    #[test]
    fn rejects_duplicate_keys_trailing_tokens_and_leading_zeros() {
        assert!(JsonValue::parse(r#"{"a": 1, "a": 2}"#).is_err());
        assert!(JsonValue::parse(r#"{"a": 1} extra"#).is_err());
        assert!(JsonValue::parse(r#"01"#).is_err());
        assert!(JsonValue::parse(r#"{"x": "\uD800"}"#).is_err());
    }

    #[test]
    fn rejects_malformed_unicode_escapes_and_non_ascii_delimiters_without_panicking() {
        // Multibyte UTF-8 inside a \uXXXX slice must return JsonError, never panic.
        assert!(JsonValue::parse(r#""\u123é""#).is_err());
        assert!(JsonValue::parse(r#""\u12é""#).is_err());
        assert!(JsonValue::parse(r#""\ué""#).is_err());
        // Leading '+' or '-' is not valid RFC 8259 hex.
        assert!(JsonValue::parse(r#""\u+041""#).is_err());
        assert!(JsonValue::parse(r#""\u-041""#).is_err());
        // Invalid non-ASCII escape and unexpected non-ASCII delimiters.
        assert!(JsonValue::parse(r#""\é""#).is_err());
        assert!(JsonValue::parse("[1é]").is_err());
        assert!(JsonValue::parse(r#"{"a"é: 1}"#).is_err());
        assert!(JsonValue::parse(r#"{"a": 1é}"#).is_err());
        assert!(JsonValue::parse("é").is_err());
    }
}
