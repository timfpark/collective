import { strict as assert } from "node:assert";
import { test } from "node:test";
import objectTable from "../vectors/public-object-v1/bindings.json" with { type: "json" };
import historyTable from "../vectors/public-history-v1/bindings.json" with { type: "json" };
import table from "../vectors/public-filesystem-v1/bindings.json" with { type: "json" };
import { PublicReader, VerificationError } from "./public.mjs";
import { binary, checkHex, expandHex, loadExamples } from "./fixtures.mjs";
import { FilesystemReader, filesystemBounds, firstCut } from "./filesystem.mjs";
import { FilesystemBuild, encode, numberedEntries } from "./filesystem-build.mjs";
import { FilesystemWalk } from "./filesystem-walk.mjs";

const objects = new PublicReader(objectTable, historyTable);
const reader = new FilesystemReader(objects, table);
const format = "public-filesystem-v1";
const groups = { valid: 57, boundary: 79, contextual: 35, malformed: 86 };
const { manifest, cases } = loadExamples(format, filesystemBounds, "frozen-on-approved-merge", Object.keys(groups));
for (const [group, count] of Object.entries({ ...groups, gear: 7, builds: 36, reads: 86 })) {
  assert.equal(manifest[group].length, count, group);
  assert.equal(new Set(manifest[group].map(row => row.id)).size, count, group);
}
const examples = new Map(cases.map(example => [example.row.id, example]));
assert.equal(examples.size, cases.length);
// Index unverified bytes by the claimed CID. A malformed example must not
// replace the intact object it impersonates.
const available = new Map();
for (const { group, row, raw } of cases) {
  if (group !== "malformed" || !available.has(row.cid)) available.set(row.cid, raw);
}

function example(name) {
  assert(examples.has(name), `Unknown example: ${name}`);
  return examples.get(name);
}

function cid(name) {
  return example(name).row.cid;
}

function content(hex) {
  const expanded = expandHex(hex);
  const bytes = binary(expanded);
  assert(bytes.toString("hex") === expanded, "Noncanonical content hex");
  return bytes;
}

function logical({ content_hex, entries, children, ...value }) {
  if (content_hex !== undefined) value.content = content(content_hex);
  if (entries) {
    value.entries = entries.flatMap(entry => {
      if (!("numbered" in entry)) return entry;
      const { numbered, count, cid } = entry;
      assert(Number.isInteger(count) && count > 0 && count <= filesystemBounds.DirectoryEntries);
      return numberedEntries(numbered, count, cid);
    });
  }
  if (children) {
    value.children = children.flatMap(({ repeat = 1, ...child }) => {
      assert(Number.isInteger(repeat) && repeat > 0 && repeat <= filesystemBounds.FlatParts);
      return Array(repeat).fill(child);
    });
  }
  return value;
}

function expectProblem(operation, expected) {
  if (typeof expected.actual === "string") expected = { ...expected, actual: BigInt(expected.actual) };
  assert.throws(operation, error => {
    if (!(error instanceof VerificationError)) throw error;
    assert.deepEqual(error.problem, expected);
    return true;
  });
}

for (const { row, raw } of cases) {
  test(`${format}/${row.file}`, () => {
    checkHex(raw, row.raw_hex, "raw_hex");
    const read = () => {
      const envelope = objects.verify(row.cid, raw);
      assert.deepEqual(envelope.links, row.links);
      return reader.decode(envelope, { keyed: row.keyed });
    };
    if (row.expected_error) return expectProblem(read, row.expected_error);
    const decoded = read();
    const expected = logical(row.value);
    assert.deepEqual(decoded, expected);
    assert(encode(reader, expected).equals(raw), "logical fields encode differently");
    assert(encode(reader, decoded).equals(raw), "decoded fields re-encode differently");
  });
}

for (const { id, content_hex, first_cut } of manifest.gear) {
  test(`${format}/Gear: ${id}`, () => {
    assert.equal(firstCut(content(content_hex)), first_cut);
  });
}

function block(name) {
  const { row, raw } = example(name);
  return reader.decode(objects.verify(row.cid, raw)).content;
}

for (const row of manifest.builds) {
  test(`${format}/build: ${row.id}`, () => {
    assert.notEqual("root" in row, "expected_error" in row);
    const build = new FilesystemBuild(reader);
    const make = () => {
      if (row.buffers) return build.file(row.buffers.map(([name, n]) => [block(name), n]));
      if ("numbered" in row) return build.numbered(row.numbered);
      return build.chain(row.chain);
    };
    if (row.expected_error) return expectProblem(make, row.expected_error);
    const root = make();
    assert.equal(root, cid(row.root));
    assert(build.objects.get(root).equals(example(row.root).raw), "different root bytes");

    const reachable = new Set([root]);
    for (const id of reachable) {
      const envelope = objects.verify(id, build.objects.get(id), "Local");
      reader.decode(envelope);
      for (const child of envelope.links) reachable.add(child);
    }
    assert.equal(reachable.size, row.objects);
    if (row.chain) {
      const walk = new FilesystemWalk(reader, build.objects);
      const result = walk.read(root, { operation: "range", path: row.chain, range: [0, 0] });
      assert.deepEqual(result, Buffer.alloc(0));
      assert.deepEqual(walk.visits, [...reachable]);
    }
  });
}

for (const row of manifest.reads) {
  test(`${format}/proof: ${row.id}`, () => {
    const { root, operation, path, range, window, omit, max_objects, visits, expect, expected_error } = row;
    assert.notEqual("expect" in row, "expected_error" in row);
    const missing = omit === undefined ? undefined : cid(omit);
    const requests = [];
    const source = {
      get(id) {
        requests.push(id);
        return id === missing ? undefined : available.get(id);
      },
    };
    const walk = new FilesystemWalk(reader, source, { max_objects });
    const read = () => walk.read(cid(root), { operation, path, range, window });
    if (expected_error) {
      expectProblem(read, expected_error);
    } else if (operation === "list") {
      const entries = expect.entries.flatMap(name => logical(example(name).row.value).entries);
      assert.deepEqual(read(), entries);
    } else {
      assert.deepEqual(read(), operation === "range" ? content(expect) : expect);
    }
    assert.deepEqual(walk.visits, visits.map(name => examples.has(name) ? cid(name) : name));
    assert.deepEqual(requests, visits.filter(name => examples.has(name)).map(cid));
  });
}

const retired = "cd141aa5c3a745ef9d857216e6390c5a";
test("only the isolated, exact filesystem table selects these schemas", () => {
  for (const change of [
    { status: "test-only" }, { table_version: 2 }, { object_bindings: "bindings.json" },
    { symbols: { FS_NS: historyTable.namespace_uuid } },
    { symbols: { FS_NS: retired } },
    { schemas: { ...table.schemas, data: { type: "data", version: "2" } } },
    { schemas: { ...table.schemas, directory: table.schemas["directory-leaf"] } },
  ]) {
    assert.throws(() => new FilesystemReader(objects, { ...table, ...change }), assert.AssertionError);
  }
  const envelope = objects.verify(cid("root"), example("root").raw);
  assert.throws(() => objects.prefix(envelope), /UnsupportedSchema/);
});

test("neither reader recognizes the seven retired schemas, even below a supported directory", () => {
  for (const profile of [reader, new FilesystemReader(objects, table, { testInlineV2: true })]) {
    for (const type of Object.keys(table.schemas)) {
      const { row, raw } = example(`retired-${type}`);
      expectProblem(() => profile.decode(objects.verify(row.cid, raw)), {
        step: 6, fault: "PostCid", code: "UnsupportedSchema", cid: row.cid,
        namespace_uuid: retired, type, version: "1",
      });
    }
    const read = path => new FilesystemWalk(profile, available).read(cid("retired-child"), { operation: "file", path });
    assert.deepEqual(read("page"), Buffer.from("1890"));
    expectProblem(() => read("note"), example("retired-inline-file").row.expected_error);
  }
});

test("reject every draft octet in expected, visible and referenced CIDs and all profile slots", () => {
  const { row, raw } = example("wrong-kind");
  const codec = objects.verify(row.cid, raw).envelopeLength;
  const ref = raw.length - row.links[0].length / 2;
  for (let octet = 0x80; octet <= 0xfe; octet++) {
    const id = octet.toString(16);
    for (const offset of [0, 1]) {
      const expected = binary(row.cid);
      expected[offset] = octet;
      expectProblem(() => objects.verify(expected.toString("hex"), raw),
        { step: 1, fault: "Unverifiable", code: "DraftNotAllowed", id });
    }
    for (const [step, offsets] of [
      [2, [0, 2, 3]], [3, [codec, codec + 1, codec + 2, codec + 3]], [6, [ref, ref + 1]],
    ]) {
      for (const offset of offsets) {
        const changed = Buffer.from(raw);
        changed[offset] = octet;
        expectProblem(() => reader.decode(objects.verify(objects.cid(changed), changed)),
          { step, fault: "PostCid", code: "DraftNotAllowed", id });
      }
    }
  }
});

test("an unread part proves nothing; even damage outside a requested slice fails on opening it", () => {
  const source = new Map(available);
  const damaged = Buffer.from(example("minimum").raw);
  damaged[damaged.length - 1] ^= 1;
  source.set(cid("minimum"), damaged);
  const read = start => new FilesystemWalk(reader, source).read(cid("repeat"),
    { operation: "range", range: [start, start + 1] });
  assert.deepEqual(read(0), Buffer.of(0));
  expectProblem(() => read(65_536), {
    step: 1, fault: "Local", code: "CorruptLocalData", computed_cid: objects.cid(damaged),
  });
});

test("crossing into a repeated part charges another object, raw bytes and full-part work", () => {
  const prefix = ["repeat", "anchor", "minimum"];
  const max_bytes = prefix.reduce((sum, name) => sum + example(name).raw.length, 0);
  for (const budget of [{ max_objects: prefix.length }, { max_bytes }, { max_work: 3 + 2 * 65_536 }]) {
    const walk = new FilesystemWalk(reader, available, budget);
    expectProblem(() => walk.read(cid("repeat"), { operation: "range", range: [0, 131_073] }),
      { step: "walk", fault: "Local", code: "ResourceLimit" });
  }
});

test("a buffer boundary inside a Gear match does not move the cut or absorb its tail", () => {
  const target = block("target");
  const build = new FilesystemBuild(reader);
  const root = build.file([[target.subarray(0, -1), 1], [target.subarray(-1), 1], [block("tail"), 1]]);
  assert.equal(root, cid("target-tail"));
});
