import { strict as assert } from "node:assert";
import { createHash, createPrivateKey, sign } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import objectTable from "../vectors/public-object-v1/bindings.json" with { type: "json" };
import historyTable from "../vectors/public-history-v1/bindings.json" with { type: "json" };
import table from "../vectors/candidate-public-collection-v1/bindings.json" with { type: "json" };
import { PublicReader } from "./public.mjs";
import { binary, checkHex, checkRoundTrip, loadExamples, readCase, text, u } from "./fixtures.mjs";
import { CollectionReader, be64, collectionBounds, governanceInput } from "./collection.mjs";
import { CollectionProof, checkKeys } from "./collection-proof.mjs";
import { validPublicKey, verifySignature } from "./ed25519.mjs";

const objects = new PublicReader(objectTable, historyTable);
const reader = new CollectionReader(objects, table);
const format = "candidate-public-collection-v1";
const { dir, cases, manifest } = loadExamples(format, collectionBounds, "test-only",
  ["valid", "boundary", "contextual", "malformed"]);
const examples = new Map(cases.map(example => [example.row.id, example]));
assert.equal(examples.size, cases.length);
assert.equal(cases.length, 184);
assert.equal(new Set(manifest.traces.map(trace => trace.id)).size, manifest.traces.length);
assert.equal(manifest.traces.length, 47);
for (const [name, { file, cid }] of Object.entries(manifest.directories)) {
  assert.match(name, /^directory-[0-9]+$/);
  assert.equal(file, `../public-history-v1/valid/${name}.bin`);
  const raw = readFileSync(join(dir, file));
  const envelope = objects.verify(cid, raw);
  objects.decode(objects.prefix(envelope), "branch");
  examples.set(name, { raw, row: { cid } });
}

function example(name) {
  assert(examples.has(name), `Unknown example: ${name}`);
  return examples.get(name);
}

function bytes(name) {
  return name === null ? null : example(name).raw;
}

// Rebuild the wire from logical fields, never from links, body_hex or a transcript.
function schema({ namespace_uuid, type, version }) {
  return [binary(namespace_uuid), text(type), u(version)];
}

function publicKey(key) {
  return [binary(reader.ids.ED25519), u(key.length / 2), binary(key)];
}

function quorum({ threshold, keys }) {
  return [u(threshold), u(keys.length), ...keys.flatMap(publicKey)];
}

function optional(value, encode) {
  return value === null ? [binary("00")] : [binary("01"), encode(value)];
}

function encode(kind, record) {
  const { collection_id, policy_seq, policy_cid, signatures } = record;
  const collection = binary(collection_id.slice(4));
  if (kind === "collection_text") return Buffer.from(collection_id);
  if (kind === "collection_id") return collection;
  const { ENVELOPE, CODEC, NAMESPACED, HEAD, HEAD_V1, ENDORSEMENT, ENDORSEMENT_V1 } = reader.ids;
  if (kind === "genesis" || kind === "policy") {
    const { prev_policy_cid, genesis_salt, genesis_cid_format, next_policy_format } = record;
    const links = kind === "genesis" ? [] : [binary(prev_policy_cid)];
    const linkage = kind === "genesis" ? [binary(genesis_salt + genesis_cid_format)]
      : [collection, binary("00" + prev_policy_cid)];
    return Buffer.concat([
      binary(ENVELOPE), u(links.length), ...links, binary(CODEC + NAMESPACED + "0000"),
      ...schema(reader.schema), u(policy_seq), ...linkage,
      binary(next_policy_format.ids), ...schema(next_policy_format),
      ...quorum(record.governance), ...quorum(record.publishers), u(record.min_head_seq),
    ]);
  }
  const head = kind === "head";
  const fields = head ? [
    u(record.seq), u(record.publication_number), binary(record.target_cid),
    ...optional(record.prev_head_hash, binary), ...optional(record.history_index, binary),
    ...optional(record.issued_at, be64), ...optional(record.valid_until, be64),
  ] : [];
  return Buffer.concat([
    Buffer.from("\0COLCOLL"), binary(head ? HEAD + HEAD_V1 : ENDORSEMENT + ENDORSEMENT_V1),
    collection, u(policy_seq), binary(policy_cid), ...fields, u(signatures.length),
    ...signatures.flatMap(({ key, signature }) => [
      ...publicKey(key), u(signature.length / 2), binary(signature),
    ]),
  ]);
}

function decode(kind, raw, { cid, collection_id }) {
  switch (kind) {
    case "collection_id":
    case "collection_text":
      return reader.identifier(kind, raw);
    case "genesis":
    case "policy":
      return reader.policy(kind, raw, { cid, collection_id });
    case "head": {
      const head = reader.detached(kind, raw);
      reader.checkPreviousHash(head);
      return head;
    }
    case "endorsement":
      return reader.detached(kind, raw);
    default:
      assert.fail(`Unknown operation: ${kind}`);
  }
}

for (const { group, row, raw } of cases) {
  test(`${format}/${row.file}`, () => {
    const { id, file, kind, raw_hex, expected_error, ...fields } = row;
    checkHex(raw, raw_hex, "raw_hex");
    if (kind === "commit" || kind === "history_index") {
      const history = { ...row, kind: kind.replace("_", "-") };
      checkRoundTrip(objects, history, raw, readCase(objects, history, raw));
      return;
    }
    if (kind === "genesis") assert.equal(objects.cid(raw), fields.cid);
    if (expected_error) {
      assert.throws(() => decode(kind, raw, fields), { problem: expected_error });
      return;
    }
    const decoded = decode(kind, raw, fields);
    assert.deepEqual(decoded, fields);
    assert(encode(kind, fields).equals(raw), "logical fields encode differently");
    assert(encode(kind, decoded).equals(raw), "decoded fields re-encode differently");
    if (kind === "collection_id" || kind === "collection_text") {
      assert.equal(decoded.collection_id, reader.collectionId(bytes("genesis")));
    }
    if (decoded.links) {
      const envelope = objects.verify(decoded.cid, raw);
      assert.equal(envelope.raw, raw);
      assert.deepEqual(envelope.links, fields.links);
      if (group !== "contextual") checkKeys(kind, decoded);
    }
    if (decoded.signatures && group !== "contextual") {
      for (const { key, signature } of decoded.signatures) {
        assert(verifySignature(binary(key), binary(decoded.transcript_hex), binary(signature)));
      }
    }
  });
}

function start(name, budget) {
  const { row, raw } = example(name);
  return new CollectionProof(reader, row.collection_id, raw, budget);
}

function apply(proof, step) {
  if ("epoch" in step) return proof.install(step.epoch, bytes(step.certificate), bytes(step.policy));
  const { head, commit, historical, minimum, now } = step;
  return proof.update(bytes(head), bytes(commit), { historical, minimum, now });
}

const sharedEvidence = new Map();
for (const trace of manifest.traces) {
  test(`${format}/trace: ${trace.id}`, () => {
    if (trace.expected_error) {
      assert.throws(() => start(trace.genesis), { problem: trace.expected_error });
      return;
    }
    const proof = start(trace.genesis);
    for (const step of trace.steps) {
      const label = step.head ?? `epoch ${step.epoch} (${step.certificate})`;
      if (typeof step.expect === "string") assert.equal(apply(proof, step), step.expect, label);
      else assert.throws(() => apply(proof, step), { problem: step.expect }, label);
    }
    const { epoch, floor, proven } = trace.final;
    assert.equal(proof.epoch, epoch);
    assert.deepEqual(proof.floor, floor);
    assert.equal(proof.proven?.body_hex ?? null, proven === null ? null : example(proven).row.body_hex);

    if (trace.same_evidence) {
      const policy = trace.same_evidence === "policy";
      const group = policy ? proof.policyEvidence.get("1") : proof.headEvidence.get("0:1");
      assert.equal(group.overlaps.size, trace.overlaps);
      const bodies = trace.steps.map(step => policy
        ? example(step.policy).row.cid : example(step.head).row.body_hex);
      assert.deepEqual([...group.candidates.keys()], [...new Set(bodies)].sort());
      const evidence = {
        candidates: [...group.candidates].map(([body, votes]) => [body, [...votes]]),
        overlaps: [...group.overlaps].sort(),
      };
      if (!sharedEvidence.has(trace.same_evidence)) sharedEvidence.set(trace.same_evidence, evidence);
      assert.deepEqual(evidence, sharedEvidence.get(trace.same_evidence));
    }
  });
}

test("verify every policy through the chain bound, then stop before the next input", () => {
  const chain = manifest.chain;
  const proof = start(chain.genesis);
  const { collection_id, governance, publishers, next_policy_format, min_head_seq } = proof.policies[0];
  // Built-in signing expands only the documented synthetic fixture. Verification
  // of every generated endorsement uses the same strict arithmetic as the traces.
  const { key } = reader.detached("endorsement", bytes("daily")).signatures[0];
  const seed = createHash("sha256").update(`${format}/fixture/daily`).digest("base64url");
  const daily = createPrivateKey({
    format: "jwk", key: { kty: "OKP", crv: "Ed25519", x: binary(key).toString("base64url"), d: seed },
  });
  assert.equal(chain.length, collectionBounds.max_policy_chain_len);
  for (let i = 1; i < chain.length; i++) {
    const policy_seq = String(i);
    const policy = encode("policy", {
      policy_seq, collection_id, prev_policy_cid: proof.policies.at(-1).cid,
      governance, publishers, next_policy_format, min_head_seq,
    });
    const authority = { collection_id, policy_seq, policy_cid: objects.cid(policy) };
    const signature = sign(null, governanceInput(authority), daily).toString("hex");
    const certificate = encode("endorsement", { ...authority, signatures: [{ key, signature }] });
    assert.equal(proof.install(policy_seq, certificate, policy), "Advance");
    if (i === chain.length - 1) {
      assert.deepEqual(policy, bytes(chain.last));
      assert.deepEqual(certificate, bytes(chain.endorsement));
    }
  }
  assert.throws(() => proof.install(String(chain.length), null, null), { problem: chain.first_excess });
});

test("a title-only publication keeps the second tree without rewriting the two-release archive", () => {
  const first = example("p1").row.cid;
  const second = example("p2").row.cid;
  const title = reader.target(example("title").row.cid, bytes("title"));
  assert.equal(reader.target(first, bytes("p1")).data_root, example("directory-1890").row.cid);
  assert.equal(reader.target(second, bytes("p2")).data_root, example("directory-1891").row.cid);
  assert.equal(title.data_root, example("directory-1891").row.cid);
  assert.deepEqual(title.parents, [second]);
  const archive = objects.verify(example("archive").row.cid, bytes("archive"));
  assert.deepEqual(objects.decode(objects.prefix(archive), "history-index").entries, [first, second]);
});

test("candidate bindings cannot be redirected, reassigned or used by the public decoder", () => {
  for (const change of [
    { object_bindings: "bindings.json" }, { history_bindings: "bindings.json" },
    { status: "frozen" }, { table_version: 2 },
    { symbols: { ...table.symbols, HEAD: table.symbols.ENDORSEMENT } },
    { symbols: { ...table.symbols, ED25519: "01" } },
    { symbols: { ...table.symbols, POLICY_NS: historyTable.namespace_uuid } },
  ]) {
    assert.throws(() => new CollectionReader(objects, { ...table, ...change }), assert.AssertionError);
  }
  const envelope = objects.verify(example("genesis").row.cid, bytes("genesis"));
  assert.throws(() => objects.prefix(envelope), /UnsupportedSchema/);
  assert.throws(() => objects.standalone("cid", bytes("binary-id")), /DraftNotAllowed/);
});

test("a flipped genesis byte fails binding before parsing; rehashing does not permit overlong LEB128", () => {
  const raw = bytes("genesis");
  const flipped = Buffer.from(raw);
  flipped[0] ^= 1;
  assert.throws(() => new CollectionProof(reader, reader.collectionId(raw), flipped), {
    problem: { step: "genesis", code: "GenesisBindingMismatch", fault: "Peer" },
  });
  const overlong = Buffer.concat([raw.subarray(0, 1), binary("8000"), raw.subarray(2)]);
  assert.throws(() => new CollectionProof(reader, reader.collectionId(overlong), overlong), {
    problem: { step: "genesis", code: "MalformedEncoding", fault: "Protocol" },
  });
});

test("changing a signed field changes the hash and invalidates the original signature", () => {
  const original = reader.detached("head", bytes("h2"));
  const { key, signature } = original.signatures[0];
  for (const name of ["changed-number", "changed-target", "changed-time"]) {
    const changed = reader.detached("head", bytes(name));
    assert.notEqual(changed.head_hash, original.head_hash);
    assert(!verifySignature(binary(key), binary(changed.transcript_hex), binary(signature)));
  }
  const proof = start("genesis");
  const altered = Buffer.from(bytes("h1"));
  altered[altered.length - 32] ^= 1;
  assert.throws(() => proof.update(altered, bytes("p1")), {
    problem: { step: "publisher", code: "InvalidSignature", fault: "Protocol" },
  });
  assert.equal(proof.floor, null);
});

test("all eight small-order Edwards points are excluded as policy keys", () => {
  const ys = [
    "00".repeat(32),
    "26e8958fc2b227b045c3f489f2ef98f0d5dfac05d3c63339b13802886d53fc05",
    "c7176a703d4dd84fba3c0b760d10670f2a2053fa2c39ccc64ec7fd7792ac037a",
  ];
  for (const y of ys) {
    const point = binary(y);
    assert(!validPublicKey(point));
    point[31] |= 0x80;
    assert(!validPublicKey(point));
  }
  assert(!validPublicKey(binary("01" + "00".repeat(31))));
  assert(!validPublicKey(binary("ec" + "ff".repeat(30) + "7f")));
});

test("local limits interrupt a proof without blaming the peer or lowering the signed floor", () => {
  const budget = bytes("genesis").length + bytes("h1").length + bytes("p1").length - 1;
  const proof = start("genesis", budget);
  assert.throws(() => proof.update(bytes("h1"), bytes("p1")), {
    problem: { step: "target", code: "ResourceLimit", fault: "Local" },
  });
  assert.deepEqual(proof.floor, ["0", "1"]);
  assert.equal(proof.proven, null);
});
