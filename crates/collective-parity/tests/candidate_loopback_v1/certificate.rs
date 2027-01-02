//! The candidate admits exactly two DER templates. This is not a TLS path verifier.

use std::net::IpAddr;
use std::time::Duration;

use super::{Ed25519KeyPair, Key, ed25519, hash, hex, public_key};

const ED25519: &[u8] = b"\x30\x05\x06\x03\x2b\x65\x70";

fn der(tag: u8, fields: &[&[u8]]) -> Vec<u8> {
    let fields = fields.concat();
    let mut bytes = vec![tag];
    match fields.len() {
        0..=127 => bytes.push(fields.len() as u8),
        128..=255 => bytes.extend([0x81, fields.len() as u8]),
        len => {
            bytes.push(0x82);
            bytes.extend(u16::try_from(len).unwrap().to_be_bytes());
        }
    }
    bytes.extend(fields);
    bytes
}

fn seq(fields: &[&[u8]]) -> Vec<u8> {
    der(0x30, fields)
}

pub fn spki(key: &Key) -> Vec<u8> {
    seq(&[ED25519, &der(3, &[&[0], key])])
}

fn utc(seconds: u64) -> Vec<u8> {
    let time = rcgen::date_time_ymd(1970, 1, 1) + Duration::from_secs(seconds);
    let text = format!(
        "{:02}{:02}{:02}{:02}{:02}{:02}Z",
        time.year() % 100,
        u8::from(time.month()),
        time.day(),
        time.hour(),
        time.minute(),
        time.second()
    );
    der(0x17, &[text.as_bytes()])
}

fn extension(id: u8, critical: bool, value: &[u8]) -> Vec<u8> {
    let flag: &[u8] = if critical { &[1, 1, 0xff] } else { &[] };
    seq(&[&[6, 3, 0x55, 0x1d, id], flag, &der(4, &[value])])
}

fn tbs(issuer: &Key, key: &Key, ip: Option<IpAddr>, issue: u64, end: u64) -> Vec<u8> {
    let id = hash(&[&spki(issuer)]);
    let cn = seq(&[b"\x06\x03\x55\x04\x03", &der(12, &[hex(&id).as_bytes()])]);
    let name = seq(&[&der(0x31, &[&cn])]);
    let extensions = if let Some(ip) = ip {
        let address = match ip {
            IpAddr::V4(ip) => ip.octets().to_vec(),
            IpAddr::V6(ip) => ip.octets().to_vec(),
        };
        seq(&[
            &extension(15, true, &[3, 2, 7, 0x80]),
            &extension(19, true, &[0x30, 0]),
            &extension(
                37,
                false,
                b"\x30\x0a\x06\x08\x2b\x06\x01\x05\x05\x07\x03\x01",
            ),
            &extension(17, true, &seq(&[&der(0x87, &[&address])])),
            &extension(35, false, &seq(&[&der(0x80, &[&id])])),
        ])
    } else {
        seq(&[
            &extension(15, true, &[3, 2, 2, 4]),
            &extension(19, true, &[0x30, 6, 1, 1, 0xff, 2, 1, 0]),
            &extension(14, false, &der(4, &[&id])),
        ])
    };
    seq(&[
        &[0xa0, 3, 2, 1, 2],
        &[2, 1, if ip.is_some() { 2 } else { 1 }],
        ED25519,
        &name,
        &seq(&[&utc(issue), &utc(end)]),
        if ip.is_some() { &[0x30, 0] } else { &name },
        &spki(key),
        &der(0xa3, &[&extensions]),
    ])
}

fn certificate(body: &[u8], signature: &[u8]) -> Vec<u8> {
    seq(&[body, ED25519, &der(3, &[&[0], signature])])
}

pub fn issue(
    ca: &Ed25519KeyPair,
    adapter: &Key,
    ip: IpAddr,
    start: u64,
    end: u64,
) -> (Vec<u8>, Vec<u8>) {
    let issuer = public_key(ca);
    let sign = |body: Vec<u8>| certificate(&body, ca.sign(&body).as_ref());
    (
        sign(tbs(&issuer, &issuer, None, start, end)),
        sign(tbs(&issuer, adapter, Some(ip), start, end)),
    )
}

pub fn read(
    raw: &[u8],
    leaf: Option<(&Key, IpAddr)>,
    issue: u64,
    end: u64,
) -> Result<Key, &'static str> {
    let (len, offset, profile, bad_sig) = match leaf {
        None => (410, 221, "ca.profile", "ca.signature"),
        Some((_, ip)) => (
            if ip.is_ipv4() { 372 } else { 386 },
            146,
            "leaf.profile",
            "leaf.signature",
        ),
    };
    if raw.len() != len {
        return Err(profile);
    }
    // Only the presented key and signature vary independently of the contact.
    // Check every surrounding octet, then verify over the original DER slice.
    let key = raw[offset..offset + 32].try_into().unwrap();
    let issuer = leaf.map_or(&key, |(ca, _)| ca);
    let body = tbs(issuer, &key, leaf.map(|(_, ip)| ip), issue, end);
    let signature = raw.last_chunk::<64>().unwrap();
    if !ed25519::canonical_point(&key) || raw != certificate(&body, signature) {
        return Err(profile);
    }
    if !ed25519::verify(issuer, &raw[4..4 + body.len()], signature) {
        return Err(bad_sig);
    }
    Ok(key)
}
