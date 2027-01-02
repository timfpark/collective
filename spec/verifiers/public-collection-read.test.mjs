import { strict as assert } from "node:assert";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import suite from "../vectors/public-collection-read-v1/manifest.json" with { type: "json" };
import records from "../vectors/public-collection-v1/manifest.json" with { type: "json" };
import table from "../vectors/public-collection-v1/bindings.json" with { type: "json" };
import objectTable from "../vectors/public-object-v1/bindings.json" with { type: "json" };
import historyTable from "../vectors/public-history-v1/bindings.json" with { type: "json" };
import { Input, PublicReader, VerificationError, recognized } from "./public.mjs";
import { CollectionReader, reject } from "./collection.mjs";
import { CollectionProof } from "./collection-proof.mjs";
import { checkHex, u } from "./fixtures.mjs";

const objects = new PublicReader(objectTable, historyTable);
const reader = new CollectionReader(objects, table);
const dir = join(import.meta.dirname, "../vectors/public-collection-read-v1");
const examples = new Map(["valid", "boundary", "contextual", "malformed"]
  .flatMap(group => records[group].map(row => [row.id, row])));
const record = name => readFileSync(join(dir, "../public-collection-v1", examples.get(name).file));
const fixture = (group, name) => readFileSync(join(dir, group, `${name}.bin`));

assert.equal(suite.format, "public-collection-read-v1");
assert.equal(suite.operation, "v1.collection.release.get");
assert.equal(suite.wire_version, "01");
assert.deepEqual(suite.bounds, {
  request: 74, replies: [65542, 131081, 65541, 65541], policies: 1024, heads: 1024,
  response_budget: 67108864,
});

function stop(code, fault = "Wire") {
  throw new VerificationError("exchange", code, {}, fault);
}

function frame(bytes, limit) {
  if (bytes.length > limit) stop("MalformedResponse");
  const input = new Input(bytes, "frame", reader.ids);
  const version = input.byte();
  if (version === 0 || version === 255) stop("MalformedResponse");
  if (version !== 1) stop("UnsupportedVersion");
  return input;
}

function request(bytes) {
  const input = frame(bytes, 74);
  const tag = input.byte();
  const { collection_id } = reader.identifier("collection_id", input.take(35));
  const page = { tag, collection_id };
  if (tag === 1) {
    const epoch = input.uvarint();
    if (epoch < 1n || epoch >= 1024n) stop("Rejected");
    page.epoch = Number(epoch);
  }
  if (tag === 1 || tag === 2) {
    page.cid = input.cid();
    if (!page.cid.startsWith(reader.cidFormat)) stop("Rejected");
  } else if (tag === 3) {
    if (!recognized("frame", input.byte(), reader.ids.SHA256) || input.byte() !== 32) stop("Rejected");
    page.hash = "0120" + input.take(32).toString("hex");
  } else if (tag !== 0) stop("Rejected");
  input.end();
  return page;
}

function reply(bytes, tag) {
  const input = frame(bytes, suite.bounds.replies[tag]);
  if (input.byte() !== tag) stop("MalformedResponse");
  const more = tag < 2 ? input.byte() : 0;
  if (more > 1) stop("MalformedResponse");
  function field() {
    const size = input.count(1, 65536);
    if (!size) stop("MalformedResponse");
    return input.take(size);
  }
  const certificate = tag === 1 ? field() : null;
  const raw = field();
  input.end();
  return { raw, certificate, more: Boolean(more) };
}

const requests = new Map();
for (const [name, row] of Object.entries(suite.requests)) {
  const bytes = fixture("requests", name);
  if (row.object) {
    assert.equal(bytes[0], 1);
    const object = objects.standalone("cid", bytes.subarray(1));
    assert.equal(object, examples.get(row.object).cid);
    requests.set(name, { object });
  } else {
    const expected = { tag: row.tag, collection_id: examples.get(row.collection).collection_id };
    if (row.previous) expected.epoch = row.epoch;
    if (row.previous || row.policy) expected.cid = examples.get(row.previous ?? row.policy).cid;
    if (row.hash) expected.hash = examples.get(row.hash).head_hash;
    const decoded = request(bytes);
    assert.deepEqual(decoded, expected);
    requests.set(name, decoded);
  }
}

test("public collection frames have exact extents and unchanged record bytes", () => {
  const files = [];
  for (const [name, row] of Object.entries(suite.replies)) {
    if (row.error || row.object) continue;
    files.push(`${name}.bin`);
    const raw = fixture("replies", name);
    if (row.raw_hex) {
      checkHex(raw, row.raw_hex, name);
      continue;
    }
    const { tag } = requests.get(row.request);
    const parts = [Buffer.of(1, tag)];
    if (tag < 2) parts.push(Buffer.of(Number(row.more)));
    for (const id of tag === 1 ? [row.certificate, row.record] : [row.record]) {
      const bytes = record(id);
      parts.push(u(bytes.length), bytes);
    }
    assert(raw.equals(Buffer.concat(parts)), name);
  }
  assert.deepEqual(readdirSync(join(dir, "replies")).sort(), files.sort());
  for (const group of ["requests", "malformed"]) {
    assert.deepEqual(readdirSync(join(dir, group)).sort(), Object.keys(suite[group]).map(s => `${s}.bin`).sort());
  }
  for (const [name, hex] of Object.entries(suite.malformed)) {
    const bytes = fixture("malformed", name);
    checkHex(bytes, hex, name);
    assert.throws(() => request(bytes), VerificationError, name);
  }
});

function checked(outcome) {
  if (outcome.endsWith("Conflict") || outcome.endsWith("Proof")) stop(outcome, "Conflict");
  return outcome;
}

function check(state, receive, { minimum, now }) {
  const { collection_id } = state;
  let page = receive({ tag: 0, collection_id });
  if (reader.collectionId(page.raw) !== collection_id) reject("genesis", "GenesisBindingMismatch");
  state.proof ??= new CollectionProof(reader, collection_id, page.raw, state.budget);
  const { proof } = state;
  let epoch = 0;
  while (page.more) {
    if (epoch + 1 >= 1024) reject("chain", "BoundsExceeded");
    const previous = proof.policies[epoch];
    reader.checkPin(previous.next_policy_format);
    page = receive({ tag: 1, collection_id, epoch: ++epoch, cid: previous.cid });
    try {
      checked(proof.install(String(epoch), page.certificate, page.raw));
    } catch (error) {
      if (!page.more || error.problem?.code !== "PolicyRollback") throw error;
    }
  }
  if (epoch < Number(proof.epoch)) reject("order", "PolicyRollback");
  const current = receive({ tag: 2, collection_id, cid: proof.policies[epoch].cid });
  const floor = proof.floor;

  function prove(raw, depth) {
    const options = { historical: depth > 0, minimum: minimum?.split(":"), now };
    let outcome;
    let prior;
    for (let pass = 0; pass < 2; pass++) {
      prior = proof.proven;
      try {
        outcome = checked(proof.update(raw, null, options));
        break;
      } catch (error) {
        if (!(error instanceof VerificationError) || error.problem.fault !== "Gap") throw error;
        const head = reader.detached("head", raw);
        if (error.problem.code === "MissingTarget") {
          const commit = receive({ object: head.target_cid });
          outcome = checked(proof.update(raw, commit, options));
          break;
        }
        if (pass || !head.prev_head_hash) throw error;
        if (depth + 1 >= 1024) reject("continuity", "ResourceLimit");
        const past = receive({ tag: 3, collection_id, hash: head.prev_head_hash });
        const parent = reader.detached("head", past.raw);
        if (parent.head_hash !== head.prev_head_hash) stop("MalformedResponse");
        if (BigInt(parent.policy_seq) > BigInt(head.policy_seq) ||
            (parent.policy_seq === head.policy_seq && BigInt(parent.seq) >= BigInt(head.seq))) {
          reject("continuity", "PredecessorMismatch");
        }
        prove(past.raw, depth + 1);
      }
    }
    if (!depth && floor !== proof.floor && outcome === "Replay") {
      return prior?.target_cid === proof.proven.target_cid ? "Refresh" : "Advance";
    }
    return outcome;
  }
  return prove(current.raw, 0);
}

for (const trace of suite.traces) {
  test(`${suite.format}/${trace.id}`, () => {
    const state = { collection_id: examples.get(trace.collection).collection_id, budget: trace.budget };
    for (const action of trace.checks) {
      const pending = [...action.receive];
      function receive(expected) {
        const name = pending.shift();
        const row = suite.replies[name];
        assert(row, `unexpected request for ${JSON.stringify(expected)}`);
        assert.deepEqual(requests.get(row.request), expected);
        if (row.error === "NotFound") {
          if (expected.object) reject("target", "MissingTarget");
          if (expected.tag === 1) reject("chain", "MissingPolicy");
          if (expected.tag === 3) reject("continuity", "MissingHead");
        }
        if (row.error) stop(row.error);
        if (!expected.object) return reply(fixture("replies", name), expected.tag);
        const raw = record(row.object);
        if (objects.cid(raw) !== expected.object) stop("IntegrityMismatch");
        return raw;
      }
      let result;
      try {
        result = check(state, receive, action);
      } catch (error) {
        if (!(error instanceof VerificationError)) throw error;
        const { step, code, fault } = error.problem;
        result = step === "frame" ? "MalformedResponse" : fault === "Wire" ? code : `${fault}/${code}`;
      }
      assert.equal(result, action.expect);
      assert.deepEqual(pending, []);
      assert.equal(state.proof?.floor?.join(":") ?? null, action.floor ?? null);
      assert.equal(state.proof?.proven?.body_hex, examples.get(action.proven)?.body_hex);
    }
  });
}
