import { strict as assert } from "node:assert";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import { binary, checkHex, loadExamples } from "./fixtures.mjs";
import { VerificationError } from "./public.mjs";
import {
  bounds, core, directory, encode, file, firstCut, namespace, numbered, packDirectory,
} from "./filesystem-fixtures.mjs";
import { decode, read } from "./filesystem-proofs.mjs";

const { dir, cases, manifest } = loadExamples("public-filesystem-v1", bounds, "frozen-on-approved-merge",
  ["valid", "boundary", "contextual", "malformed"]);
const objects = new Map();
const ids = new Map();
const values = new Map();

test("changes to the reviewed specification or vector set require requalification", () => {
  const digest = path => createHash("sha256").update(readFileSync(join(dir, path))).digest("hex");
  assert.equal(digest("../../formats/public-filesystem-v1.md"),
    "9326ad536c2dcf73ecec51f67da051234e3620dd95f1e9843f6645d9d17c5ae5");
  const files = ["README.md", "bindings.json", "manifest.json", "editions.json", ...cases.map(c => c.row.file)];
  const suite = createHash("sha256");
  for (const path of files.sort()) suite.update(`${digest(path)}  ${path}\n`);
  assert.equal(suite.digest("hex"), "3c750b3ca6b7fbb01809bfc7ff67e62e65155103415cc8fc47c3f13112763acf");
});

function cid(id) {
  assert(ids.has(id), `Unknown fixture: ${id}`);
  return ids.get(id);
}

function bytes(hex) {
  return binary(typeof hex === "string" ? hex : hex.map(part =>
    typeof part === "string" ? part : part.repeat.repeat(part.count)).join(""));
}

function expand({ schema, content_hex, entries, children, ...fields }) {
  if (content_hex !== undefined) return { schema, content: bytes(content_hex) };
  if (entries) {
    return { schema, entries: entries.flatMap(e => e.numbered === undefined ? e :
      Array.from({ length: e.count }, (_, i) => numbered(e.numbered + i, e.cid))) };
  }
  if (children) {
    fields.children = children.flatMap(({ repeat = 1, ...child }) => Array(repeat).fill(child));
  }
  return { schema, ...fields };
}

function problem(operation, expected) {
  assert.throws(operation, error => {
    if (!(error instanceof VerificationError)) throw error;
    const actual = { ...error.problem };
    if (typeof actual.actual === "bigint") actual.actual = actual.actual.toString();
    assert.deepEqual(actual, expected);
    return true;
  });
}

for (const { row, raw } of cases) {
  assert(!ids.has(row.id), row.id);
  ids.set(row.id, row.cid);
  if (row.expected_error?.step !== 1) {
    if (objects.has(row.cid)) assert(objects.get(row.cid).equals(raw), row.id);
    objects.set(row.cid, raw);
  }
  if (!row.expected_error) values.set(row.id, expand(row.value));
  test(`filesystem object: ${row.file}`, () => {
    checkHex(raw, row.raw_hex, row.file);
    if (row.expected_error) {
      if (row.expected_error.step > 1) assert.equal(core.cid(raw), row.cid);
      if (row.expected_error.step > 2) assert.deepEqual(core.verify(row.cid, raw).links, row.links);
      problem(() => decode(row.cid, raw, { keyed: row.keyed }), row.expected_error);
      return;
    }
    const envelope = core.verify(row.cid, raw);
    assert.deepEqual(envelope.links, row.links);
    const value = decode(row.cid, raw);
    assert.deepEqual(value, values.get(row.id));
    assert(encode(value).equals(raw), "round trip changed the bytes");
    assert(encode(values.get(row.id)).equals(raw), "logical fields encode differently");
    problem(() => core.prefix(envelope), {
      step: 6, fault: "PostCid", code: "UnsupportedSchema", cid: row.cid,
      namespace_uuid: namespace, type: value.schema, version: "1",
    });
  });
}

for (const { id, content_hex, first_cut } of manifest.gear) {
  test(`Gear: ${id}`, () => assert.equal(firstCut(bytes(content_hex)), first_cut));
}

function buffers(runs) {
  return runs.flatMap(([id, count]) => Array(count).fill(values.get(id).content));
}

function writer(store) {
  return value => {
    const raw = encode(value);
    const key = core.cid(raw);
    if (store.has(key)) assert(store.get(key).equals(raw), `Conflicting bytes for ${key}`);
    else store.set(key, raw);
    return key;
  };
}

for (const example of manifest.builds) {
  test(`filesystem construction: ${example.id}`, () => {
    const store = new Map();
    const put = writer(store);
    function build() {
      if (example.buffers) return file(buffers(example.buffers), put);
      const empty = put(values.get("empty-file"));
      if (example.numbered !== undefined) {
        return packDirectory(example.numbered, i => numbered(i, empty), put);
      }
      let child = empty;
      for (const [i, name] of example.chain.split("/").reverse().entries()) {
        child = directory([{ name, kind: i ? "directory" : "file", cid: child }], put);
      }
      return child;
    }
    if (example.expected_error) return problem(build, example.expected_error);
    const root = build();
    assert.equal(root, cid(example.root));
    assert.equal(store.size, example.objects);
    assert(objects.get(root).equals(store.get(root)));
    if (example.chain || example.numbered > bounds.DirectoryEntries + 1) {
      assert.equal(reachable(store, root).size, example.objects);
    } else {
      assert.deepEqual(store, reachable(objects, root));
    }
    if (example.chain) {
      const visits = [];
      assert.equal(read(store, { root, path: example.chain, operation: "range", range: [0, 0] }, visits), "");
      assert.equal(visits.length, example.objects);
    }
    if (example.numbered) {
      const path = numbered(example.numbered - 1).name;
      assert.deepEqual(read(store, { root, path, operation: "lookup" }, []),
        { kind: "file", cid: cid("empty-file") });
    }
  });
}

for (const example of manifest.reads) {
  test(`filesystem proof: ${example.id}`, () => {
    const store = new Map(objects);
    if (example.omit) assert(store.delete(cid(example.omit)));
    const visits = [];
    const run = () => read(store, { ...example, root: cid(example.root) }, visits);
    const { expect, expected_error } = example;
    if (expected_error) problem(run, expected_error);
    else if (example.operation === "list") {
      assert.deepEqual(run(), expect.entries.flatMap(id => values.get(id).entries));
    } else assert.deepEqual(run(), expect);
    assert.deepEqual(visits, example.visits.map(id => ids.get(id) ?? id));
  });
}

function reachable(store, root) {
  const result = new Map();
  const pending = new Set([root]);
  for (const key of pending) {
    const { raw, links } = core.verify(key, store.get(key), "Local");
    result.set(key, raw);
    for (const child of links) pending.add(child);
  }
  return result;
}

function clean(checkpoint) {
  const store = new Map();
  const put = writer(store);
  const empty = put(values.get("empty-file"));
  const entries = Array.from({ length: checkpoint.names }, (_, i) => numbered(i, empty));
  if (checkpoint.rename) {
    const [from, to] = checkpoint.rename;
    entries.find(e => e.name === from).name = to;
  }
  const album = directory(entries.reverse(), put);
  const clip = file(buffers(checkpoint.buffers), put);
  const archive = directory([
    { name: "clip.bin", kind: "file", cid: clip },
    { name: "album", kind: "directory", cid: album },
  ], put);
  const root = directory([
    { name: "archive", kind: "directory", cid: archive },
    { name: ".keep", kind: "file", cid: empty },
  ], put);
  return { root, store };
}

// Reopen the previous file, preserving occurrences without expanding repeated GiB inputs.
function editedContents(store, root, edit) {
  if (edit.replace) return buffers(edit.replace);
  const cache = new Map();
  function parts(key) {
    if (!cache.has(key)) cache.set(key, decode(key, store.get(key)));
    const { content, children } = cache.get(key);
    return content ? [content] : children.flatMap(child => parts(child.cid));
  }
  const old = parts(root);
  if (edit.append) return old.concat(buffers(edit.append));
  if (edit.prepend) return buffers(edit.prepend).concat(old);
  const end = edit.drop ? old.shift() : old.pop();
  const count = edit.drop ?? edit.trim;
  assert(count > 0 && count <= end.length);
  if (count < end.length) {
    if (edit.drop) old.unshift(end.subarray(count));
    else old.push(end.subarray(0, end.length - count));
  }
  return old;
}

function apply(store, root, edit) {
  const put = writer(store);
  const list = path => read(store, { root, path, operation: "list" }, []);
  const top = list("");
  const archive = list("archive");
  if (edit.add || edit.remove || edit.rename) {
    const entries = list("archive/album");
    if (edit.add) entries.push({ name: edit.add, kind: "file", cid: cid("empty-file") });
    else {
      const index = entries.findIndex(e => e.name === (edit.remove ?? edit.rename[0]));
      assert(index >= 0);
      if (edit.remove) entries.splice(index, 1);
      else entries[index].name = edit.rename[1];
    }
    archive.find(e => e.name === "album").cid = directory(entries, put);
  } else {
    const clip = archive.find(e => e.name === "clip.bin");
    clip.cid = file(editedContents(store, clip.cid, edit), put);
  }
  top.find(e => e.name === "archive").cid = directory(archive, put);
  return directory(top, put);
}

test("every incremental checkpoint restores the exact clean and committed reachable byte maps", () => {
  const checkpoints = new Map(manifest.checkpoints.map(c => [c.id, c]));
  const compared = new Set();
  function compare(id, root, store) {
    const checkpoint = checkpoints.get(id);
    const fresh = clean(checkpoint);
    assert.equal(root, fresh.root, id);
    assert.equal(root, checkpoint.root, id);
    const actual = reachable(store, root);
    assert.equal(actual.size, checkpoint.objects, id);
    assert.deepEqual(actual, reachable(fresh.store, fresh.root), `clean import: ${id}`);
    assert.deepEqual(actual, reachable(objects, checkpoint.root), `locked examples: ${id}`);
    compared.add(id);
  }
  for (const history of manifest.histories) {
    let { root, store } = clean(checkpoints.get(history.from));
    compare(history.from, root, store);
    for (const edit of history.edits) {
      root = apply(store, root, edit);
      compare(edit.expect, root, store);
    }
  }
  assert.deepEqual(compared, new Set(checkpoints.keys()));
});
