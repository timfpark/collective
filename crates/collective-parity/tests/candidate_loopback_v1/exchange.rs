//! Check the wire turns against local inputs. TLS and scheduling observations
//! are synthetic data, not operations performed by this verifier.

use std::collections::BTreeSet;

use serde_json::{Value, json};

use super::{
    ALPN, Ed25519KeyPair, Examples, Record, certificate, ed25519, hash, hex, sample, text,
};

const MODE: &[u8] = b"AnonymousReader";
const HEADER: usize = 7;

fn frame(tag: u8, parts: &[&[u8]]) -> Vec<u8> {
    let payload = parts.concat();
    let mut out = b"CLB1".to_vec();
    out.push(tag);
    out.extend(u16::try_from(payload.len()).unwrap().to_be_bytes());
    out.extend(payload);
    out
}

fn select(record: &Record, reader: &[u8]) -> Vec<u8> {
    frame(
        b'S',
        &[
            MODE,
            &record.revision.to_be_bytes(),
            &record.body_id,
            reader,
        ],
    )
}

fn signing_input(record: &Record, reader: &[u8], server: &[u8], channel: &[u8; 32]) -> Vec<u8> {
    let route = record.route();
    [
        b"collective/loopback/1/proof\0".as_slice(),
        ALPN.as_bytes(),
        &record.scoped(),
        &record.peer(),
        b"ServerToReader",
        &route.endpoint(),
        &route.adapter_name,
        &select(record, reader),
        server,
        channel,
    ]
    .concat()
}

fn confirmation(select: &[u8], proof: &[u8], nonce: &[u8]) -> [u8; 32] {
    hash(&[b"collective/loopback/1/confirm\0", select, proof, nonce])
}

fn acceptance(select: &[u8], proof: &[u8], confirm: &[u8]) -> [u8; 32] {
    hash(&[b"collective/loopback/1/accept\0", select, proof, confirm])
}

pub fn rebuild(data: &Examples, name: &str, exchange: &Value, signer: &Ed25519KeyPair) {
    let record = &data.valid[text(&exchange["record"])];
    let challenge = |role: &str| {
        let value = sample(&format!("{role}/{name}"));
        assert!(hex(&value) == exchange[role], "{name}: {role}");
        value
    };
    let (r, s, u) = (challenge("r"), challenge("s"), challenge("u"));
    let channel = sample(&format!("channel/{name}"));
    let input = signing_input(record, &r, &s, &channel);
    assert!(
        hex(&input) == exchange["input_hex"],
        "{name}: signing input"
    );
    let request = select(record, &r);
    let proof = frame(b'P', &[&s, signer.sign(&input).as_ref()]);
    let confirm = frame(b'C', &[&u, &confirmation(&request, &proof, &u)]);
    let accept = frame(b'A', &[&acceptance(&request, &proof, &confirm)]);
    for (step, raw) in [
        ("select", request),
        ("proof", proof),
        ("confirm", confirm),
        ("accept", accept),
    ] {
        assert!(
            raw == data.frames[&format!("{name}-{step}")],
            "{name}: {step}"
        );
    }
}

fn received<'a>(
    data: &'a Examples,
    row: &Value,
    step: &str,
    tag: u8,
    size: usize,
) -> Result<(&'a [u8], &'a [u8]), String> {
    let name = match row["frames"].get(step) {
        Some(Value::Null) => return Err(format!("{step}.missing")),
        Some(value) => text(value).to_owned(),
        None => format!("{}-{step}", text(&row["exchange"])),
    };
    let raw = &data.frames[&name];
    let reason = if raw.is_empty() {
        "missing"
    } else if raw.len() < HEADER {
        "truncated"
    } else if !raw.starts_with(b"CLB1") {
        "version"
    } else if raw[4] != tag {
        "order"
    } else if usize::from(u16::from_be_bytes([raw[5], raw[6]])) != size {
        "length"
    } else if raw.len() < HEADER + size {
        "truncated"
    } else if raw.len() > HEADER + size {
        "surplus"
    } else {
        return Ok((raw, &raw[HEADER..]));
    };
    Err(format!("{step}.{reason}"))
}

fn revoked(row: &Value, fingerprint: &[u8; 32]) -> bool {
    row["revoked"]
        .as_array()
        .is_some_and(|list| list.contains(&json!(hex(fingerprint))))
}

fn tls_observations(data: &Examples, row: &Value, contact: &str) -> Result<(), &'static str> {
    let tls = &row["tls"];
    let record = &data.valid[contact];
    let endpoint = hex(&record.route().endpoint());
    let mismatch = |key: &str, required: &str| tls.get(key).is_some_and(|v| v != required);
    if mismatch("remote", &endpoint) || mismatch("local", &endpoint) {
        return Err("tls.endpoint");
    }
    if ["early", "tickets", "cache", "resumption", "half_rtt"]
        .iter()
        .any(|key| tls.get(*key).is_some_and(|v| v != false))
    {
        return Err("tls.config");
    }
    if tls.get("sni").is_some_and(|v| v != false) {
        return Err("tls.sni");
    }
    if tls
        .get("offer")
        .is_some_and(|offer| *offer != json!([ALPN]))
    {
        return Err("tls.offer");
    }
    let leaf = match tls.get("chain") {
        None => contact,
        Some(chain) => match chain.as_array().unwrap().as_slice() {
            [name] => text(name),
            _ => return Err("tls.chain"),
        },
    };
    let raw = &data.leaves[leaf];
    record.check_leaf(raw)?;
    if revoked(row, &hash(&[raw])) {
        return Err("tls.revoked");
    }
    if mismatch("client_version", "1.3")
        || mismatch("server_version", "1.3")
        || mismatch("client_kind", "Full")
        || mismatch("server_kind", "Full")
    {
        return Err("tls.full");
    }
    if mismatch("client_alpn", ALPN) || mismatch("server_alpn", ALPN) {
        return Err("tls.alpn");
    }
    if ["client_finished", "server_finished"]
        .iter()
        .any(|key| tls.get(*key).is_some_and(|v| v != true))
    {
        return Err("tls.finished");
    }
    Ok(())
}

#[derive(Default)]
struct Budget {
    now: u64,
    setup_limit: u64,
    elapsed: u64,
    call: u64,
    sent: u64,
    received: u64,
}

impl Budget {
    fn observe(&mut self, facts: &Value, end: u64, dial: bool) -> Result<(), &'static str> {
        let advance = |key: &str, previous: u64| {
            facts
                .get(key)
                .map_or(Some(previous), Value::as_u64)
                .filter(|&value| value >= previous)
        };
        if facts["cancelled"] == true {
            return Err("cancelled");
        }
        self.now = advance("now", self.now).ok_or("clock")?;
        self.elapsed = advance("elapsed_ms", self.elapsed).ok_or("clock")?;
        self.call = advance("call_ms", self.call).ok_or("clock")?;
        if dial {
            self.setup_limit = end.saturating_sub(self.now).min(5) * 1000;
        }
        if self.now >= end || self.elapsed >= self.setup_limit || self.call >= 30_000 {
            return Err("expired");
        }
        self.sent = advance("sent", self.sent).ok_or("limit")?;
        self.received = advance("received", self.received).ok_or("limit")?;
        if self.sent > 65_536 || self.received > 65_536 {
            return Err("limit");
        }
        Ok(())
    }
}

pub fn check(data: &Examples, row: &Value) -> Result<(), String> {
    let name = text(&row["exchange"]);
    let contact = text(&data.manifest["exchanges"][name]["record"]);
    let record = &data.valid[contact];
    if row.get("k").is_some_and(|pin| pin != &record.key_pin()) {
        return Err("dial.key".into());
    }
    if row.get("f").is_some_and(|pin| pin != &hex(&record.body_id)) {
        return Err("dial.statement".into());
    }
    let route = record.route();
    let blocked = revoked(row, &route.ca_hash)
        || [record.serving, route.ca, route.adapter]
            .iter()
            .any(|key| revoked(row, &hash(&[&certificate::spki(key)])));
    let mut budget = Budget {
        now: record.issue,
        ..Budget::default()
    };
    let mut gate = |step: &str| -> Result<(), String> {
        let facts = &row["guards"][step];
        budget
            .observe(facts, record.end, step == "dial")
            .map_err(|reason| format!("{step}.{reason}"))?;
        if let Some(id) = facts.get("live") {
            let live = Record::read(&data.records[text(id)], budget.now)?;
            if live.identity() != record.identity() {
                return Err(format!("{step}.changed"));
            }
        }
        let reason = if facts["listener"] == false {
            "listener"
        } else if facts["admitted"] == false {
            "admission"
        } else if blocked {
            "revoked"
        } else {
            return Ok(());
        };
        Err(format!("{step}.{reason}"))
    };
    let mut seen: BTreeSet<String> = row["seen"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|v| text(v).to_owned())
        .collect();
    let mut consume = |step: &str, bytes: &[u8]| {
        if bytes == [0; 32] || !seen.insert(hex(bytes)) {
            return Err(format!("{step}.challenge"));
        }
        Ok(())
    };

    gate("dial")?;
    tls_observations(data, row, contact)?;
    gate("select")?;
    let (selection, fields) = received(data, row, "select", b'S', 87)?;
    let fields = fields.strip_prefix(MODE).ok_or("select.mode")?;
    if fields[..8] != record.revision.to_be_bytes() {
        return Err("select.revision".into());
    }
    if fields[8..40] != record.body_id {
        return Err("select.body".into());
    }
    let r = &fields[40..];
    consume("select", r)?;

    gate("sign")?;
    let (proof, fields) = received(data, row, "proof", b'P', 96)?;
    let (s, signature) = fields.split_at(32);
    consume("proof", s)?;
    let channel = sample(&format!(
        "channel/{}",
        row.get("channel").map_or(name, text)
    ));
    let input = signing_input(record, r, s, &channel);
    if !ed25519::verify(&record.serving, &input, signature.try_into().unwrap()) {
        return Err("proof.signature".into());
    }

    gate("confirm")?;
    let (confirm, fields) = received(data, row, "confirm", b'C', 64)?;
    let (u, digest) = fields.split_at(32);
    consume("confirm", u)?;
    if digest != confirmation(selection, proof, u) {
        return Err("confirm.digest".into());
    }
    gate("accept")?;
    gate("flush")?;
    let (_, digest) = received(data, row, "accept", b'A', 32)?;
    if digest != acceptance(selection, proof, confirm) {
        return Err("accept.digest".into());
    }
    gate("handoff")?;
    gate("http")
}
