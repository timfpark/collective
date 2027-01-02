// Offline candidate-loopback-v1 only. No transport, key store or ambient clock.
import { createHash } from "node:crypto";
import { validPublicKey, verifySignature } from "./ed25519.mjs";

export class Refusal extends Error {}

function check(condition, label) {
  if (!condition) throw new Refusal(label);
}

const hex = bytes => bytes.toString("hex");
const octets = text => Buffer.from(text, "hex");
const join = (...parts) => Buffer.concat(parts.map(p => typeof p === "string" ? Buffer.from(p, "ascii") : p));
export const hash = (...parts) => createHash("sha256").update(join(...parts)).digest();

function u16(n) {
  const bytes = Buffer.alloc(2);
  bytes.writeUInt16BE(n);
  return bytes;
}

function u64(n) {
  const bytes = Buffer.alloc(8);
  bytes.writeBigUInt64BE(BigInt(n));
  return bytes;
}

export const ALPN = "collective-loopback/1";
const domain = name => join("collective/loopback/1/", name, "\0");
const scope = join("PublicDirect", "Server", "Ed25519");
const peerId = serving => hash(domain("peer"), scope, serving);
const addresses = {
  "127.0.0.1": octets("047f000001"),
  "::1": join(Buffer.of(6), Buffer.alloc(15), Buffer.of(1)),
};
const endpoint = ({ ip, port }) => join("DirectTcp", addresses[ip], u16(port));

function pins(serving, body) {
  return { k: hex(hash(domain("key"), scope, serving)), f: hex(hash(domain("body"), body)) };
}

// Only the two fixed DER templates, not a general-purpose X.509 decoder.
function der(tag, ...parts) {
  const value = join(...parts);
  const n = value.length;
  const length = n < 128 ? Buffer.of(n) : n < 256 ? Buffer.of(0x81, n) : join(Buffer.of(0x82), u16(n));
  return join(Buffer.of(tag), length, value);
}

const seq = (...parts) => der(0x30, ...parts);
const algorithm = octets("300506032b6570");
const spkiHeader = join(octets("302a"), algorithm, octets("032100"));
const spki = key => join(spkiHeader, key);
const certificate = (tbs, signature) => seq(tbs, algorithm, der(3, Buffer.of(0), signature));

function utc(seconds) {
  const digits = new Date(seconds * 1000).toISOString().slice(2, 19).replace(/\D/g, "");
  return der(0x17, digits, "Z");
}

function extension(last, critical, value) {
  return seq(der(6, Buffer.of(0x55, 0x1d, last)), critical ? octets("0101ff") : "", der(4, value));
}

function certificateBody({ issued, expires, ip }, ca, leaf) {
  const id = hash(spki(ca));
  const name = seq(der(0x31, seq(octets("0603550403"), der(12, hex(id)))));
  const extensions = leaf ? [
    extension(15, true, octets("03020780")),
    extension(19, true, seq()),
    extension(37, false, octets("300a06082b06010505070301")),
    extension(17, true, seq(der(0x87, addresses[ip].subarray(1)))),
    extension(35, false, seq(der(0x80, id))),
  ] : [
    extension(15, true, octets("03020204")),
    extension(19, true, octets("30060101ff020100")),
    extension(14, false, der(4, id)),
  ];
  return seq(
    octets("a003020102"), der(2, Buffer.of(leaf ? 2 : 1)), algorithm, name,
    seq(utc(issued), utc(expires)), leaf ? seq() : name, spki(leaf ?? ca),
    der(0xa3, seq(...extensions)),
  );
}

function checkCertificate(raw, record, role) {
  const leaf = role === "leaf";
  const profile = `${role}.profile`;
  check(raw.length === (leaf ? (record.ip === "::1" ? 386 : 372) : 410), profile);

  // The fixed fields before SPKI cannot contain this prefix. Rebuilding the
  // entire envelope checks its position, all DER lengths and the outer fields.
  const at = raw.indexOf(spkiHeader);
  check(at >= 0 && at + 44 <= raw.length - 64, profile);
  const presented = raw.subarray(at, at + 44);
  const key = presented.subarray(-32);
  check(validPublicKey(key), profile);
  const issuer = leaf ? record.ca : key;
  const tbs = certificateBody(record, issuer, leaf ? key : undefined);
  const signature = raw.subarray(-64);
  check(raw.equals(certificate(tbs, signature)), profile);
  // Both canonical outer sequences have four header octets. Verify the
  // original signed slice, including the inner sequence tag and length.
  check(verifySignature(issuer, raw.subarray(4, 4 + tbs.length), signature), `${role}.signature`);
  if (leaf) check(presented.equals(spki(record.adapter)), "leaf.adapter");
  return key;
}

export const readLeaf = (raw, record) => checkCertificate(raw, record, "leaf");

export function readRecord(raw, now) {
  check(raw.length <= 16_384, "contact.size");
  const kind = ["contact", "withdrawal"].find(name => {
    const prefix = domain(name);
    return raw.length >= prefix.length && raw.subarray(0, prefix.length).equals(prefix);
  });
  check(kind, "contact.domain");
  const contact = kind === "contact";
  check(contact ? [679, 691].includes(raw.length) : raw.length === 210, "contact.layout");
  const body = raw.subarray(0, -64);
  const adapterStart = body.length - (2 + 410 + 44);
  if (contact) check(body.readUInt16BE(adapterStart) === 410, "contact.layout");

  let cursor = domain(kind).length;
  function take(n) {
    const field = body.subarray(cursor, cursor + n);
    cursor += n;
    return field;
  }
  check(take(scope.length).equals(scope), "contact.scope");
  const serving = take(32);
  const peer = take(32);
  const revision = take(8).readBigUInt64BE();
  const issue = take(8).readBigUInt64BE();
  const end = take(8).readBigUInt64BE();
  const record = { kind, serving, peer, revision };
  if (contact) {
    record.endpoint = body.subarray(cursor, adapterStart);
    record.ip = raw.length === 679 ? "127.0.0.1" : "::1";
    record.port = record.endpoint.readUInt16BE(record.endpoint.length - 2);
    check(record.port !== 0 && record.endpoint.equals(endpoint(record)), "contact.endpoint");
  }
  check(revision !== 0n, "contact.revision");
  check(validPublicKey(serving), "contact.key");
  check(peer.equals(peerId(serving)), "contact.peer");
  check(verifySignature(serving, body, raw.subarray(-64)), "contact.signature");
  check(issue < end && end <= 2_524_607_999n && end - issue <= 300n, "contact.interval");
  record.issued = Number(issue);
  record.expires = Number(end);
  check(now >= record.issued, "contact.future");
  check(now < record.expires, "contact.expired");
  if (contact) {
    record.caDer = body.subarray(adapterStart + 2, -44);
    record.ca = checkCertificate(record.caDer, record, "ca");
    record.adapter = body.subarray(-32);
    check(body.subarray(-44).equals(spki(record.adapter)) && validPublicKey(record.adapter), "adapter.spki");
    check(new Set([serving, record.ca, record.adapter].map(hex)).size === 3, "adapter.distinct");
    record.adapterName = hash(domain("adapter"), body.subarray(adapterStart));
  }
  return { ...record, ...pins(serving, body) };
}

export function writeRecord(record, { serving, ca, adapter }) {
  const { kind, revision, issued, expires } = record;
  let body = join(domain(kind), scope, serving.key, peerId(serving.key), u64(revision), u64(issued), u64(expires));
  let leaf;
  if (kind === "contact") {
    function issue(key) {
      const tbs = certificateBody(record, ca.key, key);
      return certificate(tbs, ca.sign(tbs));
    }
    const root = issue();
    leaf = issue(adapter.key);
    body = join(body, endpoint(record), u16(root.length), root, spki(adapter.key));
  }
  return { raw: join(body, serving.sign(body)), leaf, pins: pins(serving.key, body) };
}

export class History {
  now = 0;
  used = new Set();

  observe(raw, now) {
    if (!Number.isSafeInteger(now) || now < this.now) this.stopped = true;
    check(!this.stopped, "history.clock");
    this.now = now;
    const next = readRecord(raw, now);
    const previous = this.latest;
    check(previous || next.kind !== "withdrawal", "history.unknown");
    if (previous) {
      check(previous.serving.equals(next.serving), "history.key");
      check(previous.kind !== "withdrawal", "history.retired");
      check(!this.conflict, "history.frozen");
      check(next.revision >= previous.revision, "history.rollback");
      if (next.revision === previous.revision) {
        if (next.f === previous.f) return "history.duplicate";
        this.conflict = next;
        return "history.conflict";
      }
    }
    if (next.kind === "withdrawal") {
      this.latest = next;
      return "history.withdrawn";
    }
    const credentials = [next.ca, next.adapter].map(hex);
    check(credentials.every(key => !this.used.has(key)), "history.reused");
    for (const key of credentials) this.used.add(key);
    this.latest = next;
    return "history.installed";
  }

  get active() {
    if (this.stopped || this.conflict || this.latest?.kind !== "contact") return null;
    return this.now < this.latest.expires ? this.latest : null;
  }
}

const mode = join("AnonymousReader");
const magic = join("CLB1");
const layout = { select: ["S", 87], proof: ["P", 96], confirm: ["C", 64], accept: ["A", 32] };

function frame(step, ...parts) {
  const payload = join(...parts);
  return join(magic, layout[step][0], u16(payload.length), payload);
}

function payload(step, raw) {
  const [tag, count] = layout[step];
  check(raw && raw.length, `${step}.missing`);
  check(raw.length >= 7, `${step}.truncated`);
  check(raw.subarray(0, 4).equals(magic), `${step}.version`);
  check(raw[4] === tag.charCodeAt(0), `${step}.order`);
  check(raw.readUInt16BE(5) === count, `${step}.length`);
  check(raw.length >= 7 + count, `${step}.truncated`);
  check(raw.length === 7 + count, `${step}.surplus`);
  return raw.subarray(7);
}

const selection = (record, r) => frame("select", mode, u64(record.revision), octets(record.f), r);

function proofInput(record, r, s, channel) {
  return join(domain("proof"), ALPN, scope, record.serving, record.peer, "ServerToReader",
    record.endpoint, record.adapterName, selection(record, r), s, channel);
}

export function writeExchange(record, { r, s, u, channel }, sign) {
  const select = selection(record, r);
  const input = proofInput(record, r, s, channel);
  const proof = frame("proof", s, sign(input));
  const confirm = frame("confirm", u, hash(domain("confirm"), select, proof, u));
  const accept = frame("accept", hash(domain("accept"), select, proof, confirm));
  return { input, frames: { select, proof, confirm, accept } };
}

function checkTls(record, tls, revoked) {
  // Only an absent override defaults to success; null means missing.
  const matches = (field, value) => !Object.hasOwn(tls, field) || tls[field] === value;
  const both = (fact, value) => matches(`client_${fact}`, value) && matches(`server_${fact}`, value);
  const address = hex(record.endpoint);
  check(matches("remote", address) && matches("local", address), "tls.endpoint");
  check(["early", "tickets", "cache", "resumption", "half_rtt"].every(k => matches(k, false)), "tls.config");
  check(matches("sni", false), "tls.sni");
  const { offer = [ALPN], chain } = tls;
  check(Array.isArray(offer) && offer.length === 1 && offer[0] === ALPN, "tls.offer");
  check(Array.isArray(chain) && chain.length === 1, "tls.chain");
  readLeaf(chain[0], record);
  const leafId = hex(hash(chain[0]));
  check(!revoked.includes(leafId), "tls.revoked");
  check(both("version", "1.3") && both("kind", "Full"), "tls.full");
  check(both("alpn", ALPN), "tls.alpn");
  check(both("finished", true), "tls.finished");
  return leafId;
}

export function session(record, { k, f, tls, channel, frames, guards, seen = [], revoked = [] }) {
  check(k === record.k, "dial.key");
  check(f === record.f, "dial.statement");
  const credentials = [spki(record.serving), spki(record.ca), spki(record.adapter), record.caDer]
    .map(bytes => hex(hash(bytes)));
  const consumed = new Set(seen);
  function challenge(step, value) {
    check(!value.equals(Buffer.alloc(32)) && !consumed.has(hex(value)), `${step}.challenge`);
    consumed.add(hex(value));
  }

  let state = {
    cancelled: false, now: record.issued, elapsed_ms: 0, call_ms: 0, received: 0, sent: 0,
    listener: true, admitted: true,
  };
  let live = record;
  let deadline;
  function gate(step) {
    const { live: evidence, ...changes } = guards[step] ?? {};
    const previous = state;
    state = { ...previous, ...changes };
    const { now, elapsed_ms, call_ms } = state;
    check(!state.cancelled, `${step}.cancelled`);
    check(["now", "elapsed_ms", "call_ms"].every(key =>
      Number.isSafeInteger(state[key]) && state[key] >= previous[key]), `${step}.clock`);
    if (step === "dial") deadline = Math.min(5000, (record.expires - now) * 1000);
    check(now < record.expires && elapsed_ms < deadline && call_ms < 30_000, `${step}.expired`);
    const needsChallenge = ["select", "sign", "confirm"].includes(step);
    check(consumed.size + Number(needsChallenge) <= 768 && ["received", "sent"].every(key =>
      Number.isSafeInteger(state[key]) && state[key] >= previous[key] && state[key] <= 65_536), `${step}.limit`);
    if (evidence !== undefined) live = evidence && readRecord(evidence, now);
    check(live?.kind === "contact" && live.revision === record.revision && live.f === record.f, `${step}.changed`);
    check(state.listener, `${step}.listener`);
    check(state.admitted, `${step}.admission`);
    check(revoked && credentials.every(id => !revoked.includes(id)), `${step}.revoked`);
  }

  gate("dial");
  credentials.push(checkTls(record, tls, revoked));
  gate("select");
  const select = payload("select", frames.select);
  check(select.subarray(0, mode.length).equals(mode), "select.mode");
  check(select.readBigUInt64BE(mode.length) === record.revision, "select.revision");
  check(hex(select.subarray(mode.length + 8, -32)) === record.f, "select.body");
  const r = select.subarray(-32);
  challenge("select", r);

  gate("sign");
  const proof = payload("proof", frames.proof);
  const s = proof.subarray(0, 32);
  challenge("proof", s);
  check(verifySignature(record.serving, proofInput(record, r, s, channel), proof.subarray(32)), "proof.signature");

  gate("confirm");
  const confirm = payload("confirm", frames.confirm);
  const u = confirm.subarray(0, 32);
  challenge("confirm", u);
  check(confirm.subarray(32).equals(hash(domain("confirm"), frames.select, frames.proof, u)), "confirm.digest");

  gate("accept");
  gate("flush");
  const accept = payload("accept", frames.accept);
  check(accept.equals(hash(domain("accept"), frames.select, frames.proof, frames.confirm)), "accept.digest");
  gate("handoff");
  gate("http");
  return "http.ready";
}
