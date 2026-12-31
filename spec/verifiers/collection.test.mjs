import { strict as assert } from "node:assert";
import { createHash, createPrivateKey, createPublicKey, sign } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import objectTable from "../vectors/public-object-v1/bindings.json" with { type: "json" };
import historyTable from "../vectors/public-history-v1/bindings.json" with { type: "json" };
import table from "../vectors/public-collection-v1/bindings.json" with { type: "json" };
import { PublicReader } from "./public.mjs";
import { binary, checkHex, checkRoundTrip, loadExamples, readCase, text, u } from "./fixtures.mjs";
import { CollectionReader, be64, collectionBounds, governanceInput } from "./collection.mjs";
import { CollectionProof, checkKeys } from "./collection-proof.mjs";
import { validPublicKey, verifySignature } from "./ed25519.mjs";

const objects = new PublicReader(objectTable, historyTable);
const reader = new CollectionReader(objects, table);
const format = "public-collection-v1";
const { dir, cases, manifest } = loadExamples(format, collectionBounds, "frozen",
  ["valid", "boundary", "contextual", "malformed"]);
const examples = new Map(cases.map(example => [example.row.id, example]));
assert.equal(examples.size, cases.length);
assert.equal(cases.length, 191);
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
    if (decoded.signatures) {
      for (const [index, { key, signature }] of decoded.signatures.entries()) {
        const valid = verifySignature(binary(key), binary(decoded.transcript_hex), binary(signature));
        assert.equal(valid, manifest.invalid_signatures[id] !== index, `signature ${index}`);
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

test("frozen bindings cannot be redirected, reassigned or confused with public history", () => {
  for (const change of [
    { object_bindings: "bindings.json" }, { history_bindings: "bindings.json" },
    { status: "test-only" }, { table_version: 2 },
    { symbols: { ...table.symbols, HEAD: table.symbols.ENDORSEMENT } },
    { symbols: { ...table.symbols, ED25519: "01" } },
    { symbols: { ...table.symbols, POLICY_NS: historyTable.namespace_uuid } },
  ]) {
    assert.throws(() => new CollectionReader(objects, { ...table, ...change }), assert.AssertionError);
  }
  const envelope = objects.verify(example("genesis").row.cid, bytes("genesis"));
  assert.throws(() => objects.prefix(envelope), /UnsupportedSchema/);
  // A host can frame an unfamiliar CID version, not use it to verify an object.
  const id = objects.standalone("cid", bytes("binary-id"));
  assert.throws(() => objects.verify(id, bytes("genesis")), /UnsupportedCidVersion/);
  assert.throws(() => reader.identifier("collection_id", binary(example("genesis").row.cid)),
    /UnsupportedFormat/);
});

test("no draft identifier is accepted in any public collection slot", () => {
  for (const [name, offsets] of [
    ["binary-id", [0, 1]], ["daily", [8, 9, 10, 11, 46, 47, 82]],
    ["h1", [8, 9, 10, 11, 46, 47, 83, 84, 123]], ["genesis", [70, 71, 72, 73, 74, 75, 76, 110]],
  ]) {
    const { raw, row } = example(name);
    for (const offset of offsets) {
      const changed = Buffer.from(raw);
      for (let id = 0x80; id <= 0xfe; id++) {
        changed[offset] = id;
        assert.throws(() => decode(row.kind, changed, {
          collection_id: reader.collectionId(changed),
        }), { problem: { step: row.kind, code: "DraftNotAllowed", fault: "PolicyGap" } });
      }
    }
  }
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

test("policy keys are checked before accepting the record's epoch", () => {
  const raw = encode("policy", {
    ...example("rotate").row, publishers: { threshold: 1, keys: ["00".repeat(32)] },
  });
  assert.throws(() => new CollectionProof(reader, reader.collectionId(raw), raw), {
    problem: { step: "genesis", code: "InvalidPublicKey", fault: "Protocol" },
  });
});

test("a history reader can frame a foreign root that a public release cannot use", () => {
  const { raw_hex, data_root } = example("p1").row;
  const foreign = "02" + data_root.slice(2);
  const raw = binary(raw_hex.replaceAll(data_root, foreign));
  const cid = objects.cid(raw);
  const envelope = objects.verify(cid, raw);
  assert.equal(objects.decode(objects.prefix(envelope), "commit").data_root, foreign);
  assert.throws(() => reader.target(cid, raw), {
    problem: { step: "target", code: "UnsupportedFormat", fault: "PostCid" },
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

function syntheticKey(label) {
  const seed = createHash("sha256").update(`${format}/test/${label}`).digest();
  const privateKey = createPrivateKey({
    key: Buffer.concat([binary("302e020100300506032b657004220420"), seed]),
    format: "der",
    type: "pkcs8",
  });
  const key = createPublicKey(privateKey).export({ format: "der", type: "spki" }).subarray(-32).toString("hex");
  return { key, privateKey };
}

function signHead(fields, signers) {
  const body = Buffer.concat([
    binary(reader.ids.HEAD_V1), binary(fields.collection_id.slice(4)),
    u(fields.policy_seq), binary(fields.policy_cid), u(fields.seq), u(fields.publication_number),
    binary(fields.target_cid), ...optional(fields.prev_head_hash, binary),
    ...optional(fields.history_index, binary), ...optional(fields.issued_at, be64),
    ...optional(fields.valid_until, be64),
  ]);
  const transcript = Buffer.concat([Buffer.from("collective.head.v1\0"), body]);
  const signatures = [...signers]
    .sort((a, b) => a.key.localeCompare(b.key))
    .map(({ key, privateKey }) => ({ key, signature: sign(null, transcript, privateKey).toString("hex") }));
  return encode("head", { ...fields, signatures });
}

function signEndorsement(policyRaw, policy_seq, collection_id, signers) {
  const authority = { collection_id, policy_seq, policy_cid: objects.cid(policyRaw) };
  const transcript = governanceInput(authority);
  const signatures = [...signers]
    .sort((a, b) => a.key.localeCompare(b.key))
    .map(({ key, privateKey }) => ({ key, signature: sign(null, transcript, privateKey).toString("hex") }));
  return encode("endorsement", { ...authority, signatures });
}

test("governance freeze blocks head replays and historical calls, and historical updates cannot exceed floor", () => {
  const frozen = start("genesis");
  assert.equal(frozen.update(bytes("h1"), bytes("p1")), "Advance");
  assert.equal(frozen.update(bytes("h2"), bytes("p2")), "Advance");
  assert.equal(frozen.install("1", bytes("daily"), bytes("rotate")), "Advance");
  assert.throws(() => frozen.update(bytes("rotate-and-publish"), null), {
    problem: { step: "target", code: "MissingTarget", fault: "Gap" },
  });
  assert.equal(frozen.install("1", bytes("other-branch"), bytes("rival")), "GovernanceForkConflict");
  // Replay at floor (order === 0n) with the previously missing commit must still fail.
  assert.throws(() => frozen.update(bytes("rotate-and-publish"), bytes("title")), {
    problem: { step: "order", code: "GovernanceFrozen", fault: "Protocol" },
  });
  // Historical call under governance freeze must also fail.
  assert.throws(() => frozen.update(bytes("h2"), bytes("p2"), { historical: true }), {
    problem: { step: "order", code: "GovernanceFrozen", fault: "Protocol" },
  });
  assert.equal(frozen.proven.body_hex, example("h2").row.body_hex);

  // Historical heads cannot advance past floor (or when floor is null), and ignore live minimum.
  const hist = start("genesis");
  assert.throws(() => hist.update(bytes("h1"), bytes("p1"), { historical: true }), {
    problem: { step: "order", code: "MissingHead", fault: "Gap" },
  });
  assert.equal(hist.floor, null);
  assert.equal(hist.proven, null);
  assert.equal(hist.update(bytes("h1"), bytes("p1")), "Advance");
  assert.throws(() => hist.update(bytes("h2"), bytes("p2"), { historical: true }), {
    problem: { step: "order", code: "MissingHead", fault: "Gap" },
  });
  assert.deepEqual(hist.floor, ["0", "1"]);
  assert.equal(hist.proven.body_hex, example("h1").row.body_hex);
  assert.throws(() => hist.update(bytes("h3"), null), {
    problem: { step: "continuity", code: "MissingHead", fault: "Gap" },
  });
  assert.equal(hist.update(bytes("h2"), bytes("p2"), { historical: true, minimum: ["0", "3"] }), "Historical");
  assert.equal(hist.proven.body_hex, example("h2").row.body_hex);
});

test("disjoint head conflicts allow historical catch-up before the conflict and invalidate later proven heads", () => {
  const gov = syntheticKey("disjoint-gov");
  const pubA = syntheticKey("disjoint-pub-a");
  const pubB = syntheticKey("disjoint-pub-b");
  const next_policy_format = example("genesis").row.next_policy_format;
  const quorum = { threshold: 1, keys: [pubA.key, pubB.key].sort() };
  const governance = { threshold: 1, keys: [gov.key] };
  const genesisRaw = encode("genesis", {
    collection_id: "col-" + "00".repeat(35), policy_seq: "0",
    genesis_salt: "11".repeat(32), genesis_cid_format: reader.cidFormat,
    next_policy_format, governance, publishers: quorum, min_head_seq: "1",
  });
  const collection_id = reader.collectionId(genesisRaw);
  const policy0Cid = objects.cid(genesisRaw);
  const p1Cid = example("p1").row.cid;
  const p2Cid = example("p2").row.cid;

  const h01Raw = signHead({
    collection_id, policy_seq: "0", policy_cid: policy0Cid, seq: "1", publication_number: "1",
    target_cid: p1Cid, prev_head_hash: null, history_index: null, issued_at: null, valid_until: null,
  }, [pubA]);
  const h01 = reader.detached("head", h01Raw);
  const h02aRaw = signHead({
    collection_id, policy_seq: "0", policy_cid: policy0Cid, seq: "2", publication_number: "2",
    target_cid: p2Cid, prev_head_hash: h01.head_hash, history_index: null, issued_at: null, valid_until: null,
  }, [pubA]);
  const h02bRaw = signHead({
    collection_id, policy_seq: "0", policy_cid: policy0Cid, seq: "2", publication_number: "1",
    target_cid: p1Cid, prev_head_hash: h01.head_hash, history_index: null, issued_at: null, valid_until: null,
  }, [pubB]);
  const h03Raw = signHead({
    collection_id, policy_seq: "0", policy_cid: policy0Cid, seq: "3", publication_number: "2",
    target_cid: p2Cid, prev_head_hash: reader.detached("head", h02aRaw).head_hash,
    history_index: null, issued_at: null, valid_until: null,
  }, [pubA]);

  // Conflict at (0, 2) must not block historical verification of earlier clean predecessor (0, 1).
  const catchup = new CollectionProof(reader, collection_id, genesisRaw);
  assert.throws(() => catchup.update(h02aRaw, null), {
    problem: { step: "continuity", code: "MissingHead", fault: "Gap" },
  });
  assert.equal(catchup.update(h02bRaw, null), "ConcurrentHeadConflict");
  assert.equal(catchup.update(h01Raw, bytes("p1"), { historical: true }), "Historical");
  assert.equal(catchup.proven.body_hex, h01.body_hex);
  assert.throws(() => catchup.update(h03Raw, null), {
    problem: { step: "order", code: "AuditRequired", fault: "Protocol" },
  });

  // A late disjoint conflict at (0, 2) must invalidate a superseded later-epoch proven head at (1, 1).
  const policy1Raw = encode("policy", {
    policy_seq: "1", collection_id, prev_policy_cid: policy0Cid,
    governance, publishers: quorum, next_policy_format, min_head_seq: "1",
  });
  const cert1Raw = signEndorsement(policy1Raw, "1", collection_id, [gov]);
  const h11Raw = signHead({
    collection_id, policy_seq: "1", policy_cid: objects.cid(policy1Raw), seq: "1", publication_number: "1",
    target_cid: p1Cid, prev_head_hash: h01.head_hash, history_index: null, issued_at: null, valid_until: null,
  }, [pubA]);

  const h11 = reader.detached("head", h11Raw);
  const superseded = new CollectionProof(reader, collection_id, genesisRaw);
  assert.equal(superseded.update(h01Raw, bytes("p1")), "Advance");
  assert.equal(superseded.install("1", cert1Raw, policy1Raw), "Advance");
  assert.equal(superseded.update(h11Raw, null), "Refresh");
  assert.equal(superseded.proven.body_hex, h11.body_hex);
  assert.equal(superseded.update(h02aRaw, null, { historical: true }), "Historical");
  assert.equal(superseded.proven.body_hex, h11.body_hex);
  assert.equal(superseded.update(h02bRaw, null, { historical: true }), "ConcurrentHeadConflict");
  assert.equal(superseded.proven.body_hex, h01.body_hex);
  assert.throws(() => superseded.update(h11Raw, null), {
    problem: { step: "order", code: "AuditRequired", fault: "Protocol" },
  });

  // A late historical head at a superseded earlier-epoch min_head_seq also succeeds without altering proven.
  const h11FirstRaw = signHead({
    collection_id, policy_seq: "1", policy_cid: objects.cid(policy1Raw), seq: "1", publication_number: "1",
    target_cid: p1Cid, prev_head_hash: null, history_index: null, issued_at: null, valid_until: null,
  }, [pubA]);
  const h11First = reader.detached("head", h11FirstRaw);
  const supersededMin = new CollectionProof(reader, collection_id, genesisRaw);
  assert.equal(supersededMin.install("1", cert1Raw, policy1Raw), "Advance");
  assert.equal(supersededMin.update(h11FirstRaw, bytes("p1")), "Advance");
  assert.equal(supersededMin.proven.body_hex, h11First.body_hex);
  assert.equal(supersededMin.update(h01Raw, null, { historical: true }), "Historical");
  assert.equal(supersededMin.proven.body_hex, h11First.body_hex);
});

test("multi-epoch gap checks intermediate epochs before reporting PredecessorMismatch", () => {
  const gov = syntheticKey("multi-epoch-gov");
  const pub = syntheticKey("multi-epoch-pub");
  const next_policy_format = example("genesis").row.next_policy_format;
  const governance = { threshold: 1, keys: [gov.key] };
  const publishers = { threshold: 1, keys: [pub.key] };
  const genesisRaw = encode("genesis", {
    collection_id: "col-" + "00".repeat(35), policy_seq: "0",
    genesis_salt: "22".repeat(32), genesis_cid_format: reader.cidFormat,
    next_policy_format, governance, publishers, min_head_seq: "1",
  });
  const collection_id = reader.collectionId(genesisRaw);
  const policy0Cid = objects.cid(genesisRaw);
  const policy1Raw = encode("policy", {
    policy_seq: "1", collection_id, prev_policy_cid: policy0Cid,
    governance, publishers, next_policy_format, min_head_seq: "1",
  });
  const policy1Cid = objects.cid(policy1Raw);
  const cert1Raw = signEndorsement(policy1Raw, "1", collection_id, [gov]);
  const policy2Raw = encode("policy", {
    policy_seq: "2", collection_id, prev_policy_cid: policy1Cid,
    governance, publishers, next_policy_format, min_head_seq: "1",
  });
  const policy2Cid = objects.cid(policy2Raw);
  const cert2Raw = signEndorsement(policy2Raw, "2", collection_id, [gov]);

  const p1Cid = example("p1").row.cid;
  const p2Cid = example("p2").row.cid;
  const h01Raw = signHead({
    collection_id, policy_seq: "0", policy_cid: policy0Cid, seq: "1", publication_number: "1",
    target_cid: p1Cid, prev_head_hash: null, history_index: null, issued_at: null, valid_until: null,
  }, [pub]);
  const h01 = reader.detached("head", h01Raw);
  const h02aRaw = signHead({
    collection_id, policy_seq: "0", policy_cid: policy0Cid, seq: "2", publication_number: "2",
    target_cid: p2Cid, prev_head_hash: h01.head_hash, history_index: null, issued_at: null, valid_until: null,
  }, [pub]);
  const h02bRaw = signHead({
    collection_id, policy_seq: "0", policy_cid: policy0Cid, seq: "2", publication_number: "1",
    target_cid: p1Cid, prev_head_hash: h01.head_hash, history_index: null, issued_at: null, valid_until: null,
  }, [pub]);
  const h11aRaw = signHead({
    collection_id, policy_seq: "1", policy_cid: policy1Cid, seq: "1", publication_number: "2",
    target_cid: p2Cid, prev_head_hash: h01.head_hash, history_index: null, issued_at: null, valid_until: null,
  }, [pub]);
  const h11bRaw = signHead({
    collection_id, policy_seq: "1", policy_cid: policy1Cid, seq: "1", publication_number: "1",
    target_cid: p1Cid, prev_head_hash: h01.head_hash, history_index: null, issued_at: null, valid_until: null,
  }, [pub]);
  const h21Raw = signHead({
    collection_id, policy_seq: "2", policy_cid: policy2Cid, seq: "1", publication_number: "2",
    target_cid: p2Cid, prev_head_hash: reader.detached("head", h11aRaw).head_hash,
    history_index: null, issued_at: null, valid_until: null,
  }, [pub]);

  const proof = new CollectionProof(reader, collection_id, genesisRaw);
  assert.equal(proof.update(h01Raw, bytes("p1")), "Advance");
  assert.equal(proof.update(h02aRaw, bytes("p2")), "Advance");
  assert.equal(proof.update(h02bRaw, null), "EquivocationProof");
  assert.equal(proof.proven.body_hex, h01.body_hex);
  assert.equal(proof.install("1", cert1Raw, policy1Raw), "Advance");
  assert.equal(proof.install("2", cert2Raw, policy2Raw), "Advance");

  // Epoch 0 is closed at (0, 2), but intermediate epoch 1 is still open at (1, 1): MissingHead (Gap).
  assert.throws(() => proof.update(h21Raw, null), {
    problem: { step: "continuity", code: "MissingHead", fault: "Gap" },
  });

  // Closing intermediate epoch 1 with a conflict at (1, 1) makes (0, 1) the known direct predecessor.
  assert.throws(() => proof.update(h11aRaw, null, { historical: true }), {
    problem: { step: "target", code: "MissingTarget", fault: "Gap" },
  });
  assert.equal(proof.update(h11bRaw, null, { historical: true }), "EquivocationProof");
  assert.throws(() => proof.update(h21Raw, null), {
    problem: { step: "continuity", code: "PredecessorMismatch", fault: "Protocol" },
  });
});
