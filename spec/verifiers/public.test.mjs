import { strict as assert } from "node:assert";
import { test } from "node:test";
import objectTable from "../vectors/public-object-v1/bindings.json" with { type: "json" };
import historyTable from "../vectors/public-history-v1/bindings.json" with { type: "json" };
import { PublicReader, VerificationError, objectBounds, historyBounds } from "./public.mjs";
import { checkHex, checkRoundTrip, loadSuite, readCase } from "./fixtures.mjs";

const reader = new PublicReader(objectTable, historyTable);
const objects = loadSuite("public-object-v1", objectBounds);
const history = loadSuite("public-history-v1", historyBounds);

function expectProblem(operation, expected) {
  assert.throws(operation, error => {
    if (!(error instanceof VerificationError)) throw error;
    assert.deepEqual(error.problem, expected);
    return true;
  });
}

for (const suite of [objects, history]) {
  for (const { row, raw } of suite.cases) {
    test(`${suite.format}/${row.file}`, () => {
      checkHex(raw, row.raw_hex, "raw_hex");
      if ("expected_error" in row) {
        const expected = row.expected_error.code === "UnsupportedSchema"
          ? { cid: row.cid, ...row.expected_error }
          : row.expected_error;
        expectProblem(() => readCase(reader, row, raw), expected);
      } else {
        checkRoundTrip(reader, row, raw, readCase(reader, row, raw));
      }
    });
  }
}

// Blind retention follows only verified envelopes, never manifest links or parents.
function retain(source, roots) {
  const pending = new Set(roots);
  const retained = new Map();
  const skipped = new Set();
  for (const cid of pending) {
    const envelope = reader.verify(cid, source.get(cid), "Local");
    retained.set(cid, envelope.raw);
    for (const child of envelope.links) {
      if (child.startsWith(reader.ids.CID + reader.ids.SHA256)) pending.add(child);
      else skipped.add(child);
    }
  }
  return { retained, skipped };
}

function open(store, cid, role, supported) {
  const envelope = reader.verify(cid, store.get(cid), "Local");
  return reader.decode(reader.prefix(envelope, { supported }), role);
}

function walk(store, tip, { max_objects, max_bytes }) {
  assert(Number.isSafeInteger(max_objects) && max_objects >= 0);
  assert(Number.isSafeInteger(max_bytes) && max_bytes >= 0);
  const visited = new Map();
  let cid = tip;
  let remaining = max_bytes;
  while (visited.size < max_objects && !visited.has(cid)) {
    const raw = store.get(cid);
    if (!raw && visited.size) return { visited, end: "gap", missing: cid };
    if (raw && raw.length > remaining) break;
    const commit = open(store, cid, "commit");
    visited.set(cid, commit);
    remaining -= raw.length;
    if (!commit.parents.length) return { visited, end: "first" };
    if (commit.parents.length !== 1) break;
    cid = commit.parents[0];
  }
  return { visited, end: "incomplete" };
}

assert(history.walks.length > 0, "Missing history walks");
for (const example of history.walks) {
  test(`history walk: ${example.id}`, () => {
    const { retained, skipped } = retain(history.objects, example.roots.map(history.cid));
    assert.equal(skipped.size, 0);
    assert.deepEqual(new Set(retained.keys()), new Set(example.retained.map(history.cid)));
    const { visited, end, missing } = walk(retained, history.cid(example.tip), example);
    assert.deepEqual([...visited.keys()], example.visited.map(history.cid));
    assert.equal(end, example.end);
    assert.equal(missing, example.missing);

    for (const [cid, { data_root }] of visited) {
      const directory = open(retained, data_root, "branch");
      const contents = directory.required_refs.map(child => open(retained, child, "text").text);
      assert.deepEqual(contents, ["year.txt", cid === history.cid("first") ? "1890" : "1891"]);
    }
  });
}

test("the walk budget charges exactly the visited commits, not their shared data", () => {
  const tip = history.cid("correction");
  const first = history.cid("first");
  const { retained } = retain(history.objects, [history.cid("page")]);
  const total = retained.get(tip).length + retained.get(first).length;
  const exact = walk(retained, tip, { max_objects: 2, max_bytes: total });
  assert.equal(exact.end, "first");
  assert.deepEqual([...exact.visited.keys()], [tip, first]);
  const short = walk(retained, tip, { max_objects: 2, max_bytes: total - 1 });
  assert.equal(short.end, "incomplete");
  assert.deepEqual([...short.visited.keys()], [tip]);
});

test("changing ancestry or a note changes the commit but not the corrected directory", () => {
  const ids = ["correction", "import", "different-note"].map(history.cid);
  const [edit, imported, differentNote] = ids.map(cid => open(history.objects, cid, "commit"));
  assert.equal(new Set(ids).size, 3);
  assert.equal(edit.data_root, history.cid("directory-1891"));
  assert.deepEqual(imported, { ...edit, parents: [] });
  assert.deepEqual(differentNote, { ...edit, message: differentNote.message });
  assert.notEqual(differentNote.message, edit.message);
});

test("a host skips unverifiable children and still retains their verifiable sibling", () => {
  const root = objects.cid("unfamiliar-siblings");
  const { retained, skipped } = retain(objects.objects, [root]);
  assert.deepEqual(skipped, new Set(["shortest-cid", "longest-cid"].map(objects.cid)));
  assert.deepEqual([...retained.keys()], [root, objects.cid("label-b")]);
});

test("an older reader can still open shared children without recognizing their parent", () => {
  const root = objects.cid("root");
  const { retained } = retain(objects.objects, [root]);
  const older = new Set(["leaf", "text"]);
  expectProblem(() => open(retained, root, "branch", older), {
    step: 6, fault: "PostCid", code: "UnsupportedSchema", cid: root,
    namespace_uuid: objectTable.namespace_uuid, ...objectTable.schemas.branch,
  });
  const branch = open(retained, root, "branch");
  assert.equal(open(retained, branch.required_refs[1], "text", older).text, "1890");
});

test("a flipped envelope byte fails hashing first, then fails its own registry if rehashed", () => {
  const cid = objects.cid("leaf");
  const changed = Buffer.from(objects.objects.get(cid));
  changed[0] ^= 1;
  const computed_cid = reader.cid(changed);
  expectProblem(() => reader.verify(cid, changed), {
    step: 1, fault: "Peer", code: "CidMismatch", computed_cid,
  });
  expectProblem(() => reader.verify(cid, changed, "Local"), {
    step: 1, fault: "Local", code: "CorruptLocalData", computed_cid,
  });
  expectProblem(() => reader.verify(computed_cid, changed), {
    step: 2, fault: "PostCid", code: "MalformedEncoding",
  });
});

test("each registry rejects every other octet, including all retired stand-ins", () => {
  const cid = objects.cid("leaf");
  const leaf = objects.objects.get(cid);
  const stages = ["PayloadCodecVersion", "Serialization", "Compression", "Encryption"];
  for (let byte = 0; byte <= 255; byte++) {
    const id = byte.toString(16).padStart(2, "0");
    function check(step, operation, unknown) {
      const problem = byte === 0 || byte === 255 ? { code: "MalformedEncoding" }
        : byte >= 128 ? { code: "DraftNotAllowed", id } : { ...unknown, id };
      expectProblem(operation, { step, fault: step === 1 ? "Unverifiable" : "PostCid", ...problem });
    }
    if (byte !== 1) {
      check(1, () => reader.verify(id + cid.slice(2), leaf), { code: "UnsupportedCidVersion" });
      check(1, () => reader.verify("01" + id + cid.slice(4), leaf), { code: "UnsupportedHashAlgorithm" });
    }
    for (const offset of [0, 2, 3, 4, 5]) {
      if (leaf[offset] === byte) continue;
      const raw = Buffer.from(leaf);
      raw[offset] = byte;
      const verify = () => reader.verify(reader.cid(raw), raw);
      if (offset === 0) check(2, verify, { code: "UnknownEnvelopeVersion" });
      else check(3, () => reader.prefix(verify()), { code: "UnsupportedCodec", stage: stages[offset - 2] });
    }
  }
});

test("a matching digest does not excuse a non-minimal link count", () => {
  const leaf = objects.objects.get(objects.cid("leaf"));
  const changed = Buffer.concat([leaf.subarray(0, 1), Buffer.from([0x80, 0]), leaf.subarray(2)]);
  expectProblem(() => reader.verify(reader.cid(changed), changed), {
    step: 2, fault: "PostCid", code: "MalformedEncoding",
  });
});

test("reject a redirected table, identifier drift and conflicting schema definitions", () => {
  const wrong = { ...historyTable, object_bindings: "bindings.json" };
  const drift = { ...objectTable, identifiers: { ...objectTable.identifiers, CODEC: "f6" } };
  const retired = { ...historyTable, namespace_uuid: "ddc03f6c4575411ba99f9e0804c2d27d" };
  const schemas = { ...objectTable.schemas, text: objectTable.schemas.leaf };
  assert.throws(() => new PublicReader(objectTable, wrong), assert.AssertionError);
  assert.throws(() => new PublicReader(drift, historyTable), assert.AssertionError);
  assert.throws(() => new PublicReader(objectTable, retired), assert.AssertionError);
  assert.throws(() => new PublicReader({ ...objectTable, schemas }, historyTable), /Conflicting schema/);
});
