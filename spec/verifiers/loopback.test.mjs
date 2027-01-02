import assert from "node:assert/strict";
import { createPrivateKey, createPublicKey, sign } from "node:crypto";
import { readdirSync, readFileSync } from "node:fs";
import test from "node:test";
import { isDeepStrictEqual } from "node:util";
import {
  ALPN, History, Refusal, hash, readLeaf, readRecord, session, writeExchange, writeRecord,
} from "./loopback.mjs";

const root = new URL("../vectors/candidate-loopback-v1/", import.meta.url);
const hex = bytes => bytes.toString("hex");
const manifest = readFileSync(new URL("manifest.json", root));
assert.equal(hex(hash(manifest)), "8b1cec977c09c8a81f5f88d97eb90b477228b99d4e77e11a5ff25637429eb24c",
  "candidate loopback manifest changed");
const vectors = JSON.parse(manifest);
assert.equal(vectors.format, "candidate-loopback-v1");
assert.equal(vectors.version, 1);
assert.equal(vectors.status, "unqualified");
assert.equal(vectors.alpn, ALPN);
const spec = readFileSync(new URL("../formats/candidate-loopback-v1.md", import.meta.url));
assert.equal(hex(hash(spec)), vectors.spec_sha256, "candidate loopback specification changed");

// Check every file, including malformed inputs, before using any wire bytes.
assert.deepEqual(readdirSync(root).sort(), ["README.md", "frames", "leaves", "manifest.json", "records"]);

function expand(description) {
  if (typeof description === "string") return description;
  const [prefix, { repeat: octet, count }] = description;
  return prefix + octet.repeat(count);
}

function binaries(group, entries) {
  const dir = new URL(`${group}/`, root);
  const files = readdirSync(dir, { withFileTypes: true });
  assert.ok(files.every(file => file.isFile()), `${group}: expected regular files`);
  assert.deepEqual(files.map(file => file.name).sort(), entries.map(([id]) => `${id}.bin`).sort());
  return new Map(entries.map(([id, description]) => {
    const file = `${id}.bin`;
    const raw = readFileSync(new URL(file, dir));
    assert.ok(hex(raw) === expand(description), `${group}/${file}: bytes differ from manifest`);
    return [id, raw];
  }));
}

const byId = row => [row.id, row.raw_hex];
const records = binaries("records", vectors.records.map(byId));
const leaves = binaries("leaves", vectors.leaves.map(byId));
const frames = binaries("frames", Object.entries(vectors.frames));
const rows = new Map(vectors.records.map(row => [row.id, row]));

// Synthetic signing is confined to the public derivation in the example guide.
const sample = label => hash("candidate-loopback-v1/example/", label);

function signer(label) {
  const privateKey = createPrivateKey({
    format: "der", type: "pkcs8",
    key: Buffer.concat([Buffer.from("302e020100300506032b657004220420", "hex"), sample(label)]),
  });
  const publicKey = createPublicKey(privateKey).export({ format: "der", type: "spki" });
  return { key: publicKey.subarray(-32), sign: input => sign(null, input, privateKey) };
}

const examples = new Map();
function example(id) {
  if (!examples.has(id)) {
    const { now, owner } = rows.get(id);
    const record = readRecord(records.get(id), now);
    const keys = { serving: signer(`owner/${owner}`) };
    if (record.kind === "contact") {
      const origin = id === "reuse" ? "one" : id; // The guide's sole credential label alias.
      keys.ca = signer(`ca/${origin}`);
      keys.adapter = signer(`adapter/${origin}`);
    }
    examples.set(id, { record, sign: keys.serving.sign, ...writeRecord(record, keys) });
  }
  return examples.get(id);
}

function observe(action) {
  try {
    const value = action();
    return { label: typeof value === "string" ? value : "Valid", value };
  } catch (error) {
    if (!(error instanceof Refusal)) throw error;
    return { label: error.message };
  }
}

function fields(record) {
  const { kind, serving, peer, revision, issued, expires, ip, port, ca, adapter, adapterName, k, f } = record;
  const common = { kind, serving: hex(serving), peer: hex(peer), revision: String(revision), issued, expires, k, f };
  return kind === "withdrawal" ? common : {
    ...common, ip, port, ca: hex(ca), adapter: hex(adapter), adapter_name: hex(adapterName),
  };
}

test(`loopback: ${records.size} signed records and names`, () => {
  for (const { id, expect, fields: expected } of vectors.records) {
    const { label, value } = observe(() => example(id));
    assert.equal(label, expect, id);
    if (!value) continue;
    const actual = fields(value.record);
    assert.deepEqual(Object.keys(actual).sort(), Object.keys(expected).sort(), `${id}: field names`);
    for (const [key, field] of Object.entries(actual)) {
      assert.ok(field === expected[key], `${id}: ${key} differs`);
    }
    assert.ok(value.raw.equals(records.get(id)), `${id}: rebuilt record differs`);
  }
});

test(`loopback: ${leaves.size} presented certificates`, () => {
  for (const { id, record, expect } of vectors.leaves) {
    const contact = example(record);
    const raw = leaves.get(id);
    const { label, value } = observe(() => readLeaf(raw, contact.record));
    assert.equal(label, expect, id);
    if (value) assert.ok(raw.equals(contact.leaf), `${id}: rebuilt leaf differs`);
  }
});

const steps = vectors.histories.flatMap(history => history.steps).length;
test(`loopback: ${vectors.histories.length} histories, ${steps} decisions and active routes`, () => {
  const route = record => record && [record.revision, record.f];
  for (const { id, steps } of vectors.histories) {
    const history = new History();
    for (const [i, step] of steps.entries()) {
      const where = `${id} step ${i + 1}`;
      const { label } = observe(() => history.observe(records.get(step.record), step.now));
      assert.equal(label, step.expect, where);
      const expected = step.active === null ? null : example(step.active).record;
      assert.ok(isDeepStrictEqual(route(history.active), route(expected)), `${where}: active route differs`);
    }
  }
});

const exchanges = Object.entries(vectors.exchanges);
test(`loopback: ${exchanges.length} synthetic proof inputs, signatures and complete exchanges`, () => {
  for (const [name, exchange] of exchanges) {
    const { record, sign } = example(exchange.record);
    const inputs = { channel: sample(`channel/${name}`) };
    for (const role of ["r", "s", "u"]) {
      inputs[role] = sample(`${role}/${name}`);
      assert.ok(hex(inputs[role]) === exchange[role], `${name}: ${role} differs`);
    }
    const rebuilt = writeExchange(record, inputs, sign);
    assert.ok(hex(rebuilt.input) === exchange.input_hex, `${name}: proof input differs`);
    for (const [step, raw] of Object.entries(rebuilt.frames)) {
      assert.ok(raw.equals(frames.get(`${name}-${step}`)), `${name}: ${step} differs`);
    }
  }
});

function observations({
  exchange, frames: overrides = {}, guards = {}, tls = {}, channel = exchange, k, f, seen, revoked,
}) {
  const id = vectors.exchanges[exchange].record;
  const { record, pins } = example(id);
  const received = {};
  for (const step of ["select", "proof", "confirm", "accept"]) {
    const name = Object.hasOwn(overrides, step) ? overrides[step] : `${exchange}-${step}`;
    assert.ok(name === null || frames.has(name), `${step}: unknown frame`);
    received[step] = name === null ? null : frames.get(name);
  }
  const gates = {};
  for (const [gate, changes] of Object.entries(guards)) {
    gates[gate] = { ...changes };
    if (changes.live) {
      assert.ok(records.has(changes.live), `${gate}: unknown record`);
      gates[gate].live = records.get(changes.live);
    }
  }
  const { chain = [id] } = tls;
  return session(record, {
    k: k === undefined ? pins.k : k, f: f === undefined ? pins.f : f, seen, revoked,
    tls: { ...tls, chain: chain?.map(name => leaves.get(name)) },
    frames: received, guards: gates, channel: sample(`channel/${channel}`),
  });
}

test(`loopback: ${vectors.sessions.length} setup decisions using ${frames.size} frame files`, () => {
  for (const { id, expect, ...inputs } of vectors.sessions) {
    const { label } = observe(() => observations(inputs));
    assert.equal(label, expect, id);
  }
});
