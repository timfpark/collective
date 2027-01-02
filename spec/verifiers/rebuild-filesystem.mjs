// Offline release replay, separate from the independent reader. Supply the
// F5b manifest on stdin. Only logical inputs and case labels carry forward.
import { strict as assert } from "node:assert";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { binary, expandHex, text, u } from "./fixtures.mjs";
import {
  bounds, core, directory, encode, file, firstCut, linksOf, namespace, numbered, packDirectory,
} from "./filesystem-fixtures.mjs";
import { read } from "./filesystem-proofs.mjs";
import { negatives } from "./filesystem-negatives.mjs";
import { VerificationError } from "./public.mjs";

const input = readFileSync(0);
assert.equal(createHash("sha256").update(input).digest("hex"),
  "f5c76a8c5d3f936d0e4efacd37a05be3ac139e328c81a807a4ffdb57af3165cd", "expected F5b");
const source = JSON.parse(input);
const header = { status: "frozen-on-approved-merge", bindings: "bindings.json", table_version: 1 };
const manifest = {
  format: "public-filesystem-v1", ...header, bounds,
  valid: [], boundary: [], contextual: [], malformed: [], gear: [], builds: [], reads: [],
  checkpoints: [], histories: [],
};
const vectors = join(import.meta.dirname, "../vectors/public-filesystem-v1");
const objects = new Map();
const names = new Map();
const ids = new Map();
const values = new Map();
function cid(id) {
  assert(ids.has(id), id);
  return ids.get(id);
}

function hex(bytes) {
  const parts = [];
  let start = 0;
  function literal(end) {
    while (start < end) {
      const next = Math.min(start + 1024, end);
      parts.push(bytes.toString("hex", start, next));
      start = next;
    }
  }
  for (let i = 0; i < bytes.length;) {
    let end = i + 1;
    while (end < bytes.length && bytes[end] === bytes[i]) end++;
    if (end - i >= 32) {
      literal(i);
      parts.push({ repeat: bytes.toString("hex", i, i + 1), count: end - i });
      start = end;
    }
    i = end;
  }
  literal(bytes.length);
  if (!parts.length) return "";
  return parts.length === 1 && typeof parts[0] === "string" ? parts[0] : parts;
}

function compact(value) {
  const { schema, content, entries, children } = value;
  if (content) return { schema, content_hex: hex(content) };
  if (entries) {
    const rows = [];
    for (const entry of entries) {
      if (entry.kind !== "file" || !/^n[0-9]{7}$/.test(entry.name)) {
        rows.push(entry);
        continue;
      }
      const n = Number(entry.name.slice(1));
      const last = rows.at(-1);
      if (last?.numbered !== undefined && last.cid === entry.cid && last.numbered + last.count === n) last.count++;
      else rows.push({ numbered: n, count: 1, cid: entry.cid });
    }
    return { schema, entries: rows };
  }
  if (!children) return value;
  const rows = [];
  for (const child of children) {
    const last = rows.at(-1);
    if (last?.cid === child.cid) last.repeat = (last.repeat ?? 1) + 1;
    else rows.push({ ...child });
  }
  return { ...value, children: rows };
}

function record(group, id, raw, fields, key = core.cid(raw)) {
  assert(!ids.has(id), id);
  ids.set(id, key);
  if (fields.expected_error?.step !== 1) {
    if (objects.has(key)) assert(objects.get(key).equals(raw));
    else names.set(key, id);
    objects.set(key, raw);
  }
  const path = `${group}/${id}.bin`;
  assert(raw.equals(readFileSync(join(vectors, path))), `different bytes: ${path}`);
  manifest[group].push({ id, file: path, raw_hex: hex(raw), cid: key, ...fields });
}

function save(group, id, value) {
  values.set(id, value);
  record(group, id, encode(value), { links: linksOf(value), value: compact(value) });
}

const entry = (name, target, kind = "file") => ({ name, kind, cid: cid(target) });
const dir = (...entries) => ({ schema: "directory", entries });
const data = content => ({ schema: "data", content });
const runs = rows => rows.flatMap(([id, copies]) => Array(copies).fill(values.get(id).content));
const original = rows => rows.map(([id, n]) => [id === "anchor" ? "former-anchor" : id, n]);
const block = ["0012", { repeat: "00", count: 65531 }, "057805"];
for (const { id, content_hex } of source.gear) {
  const name = id === "anchor" ? "former-anchor" : id;
  manifest.gear.push({ id: name, content_hex, first_cut: firstCut(binary(expandHex(content_hex))) });
}
manifest.gear.push({ id: "anchor", content_hex: block, first_cut: firstCut(binary(expandHex(block))) });
for (const { id, value } of [...source.valid, ...source.boundary]) {
  if (!["empty-file", "page", "inline-limit", "tail", "minimum", "target", "anchor", "maximum"].includes(id)) continue;
  const group = value.schema === "inline-file" && id !== "inline-limit" ? "valid" : "boundary";
  save(group, id === "anchor" ? "former-anchor" : id,
    { schema: value.schema, content: binary(expandHex(value.content_hex)) });
}
save("boundary", "anchor", data(binary(expandHex(block))));
save("valid", "empty-directory", dir());

// Label newly encountered children in construction order. Group widths,
// repeated references, byte totals and all CIDs come from the builder.
const labels = {
  "first-split": ["split-data"],
  "parts-257": ["eight", "one", "sixty-four", "one-parent"],
  "first-anchor-nine": ["nine", "sixteen", "uncut-eight"],
  "height-four": ["five-twelve", "one-grandparent"],
  "byte-spill": ["sixteen-large", "last-byte", "large-parent", "byte-parent"],
  "names-257": [...Array.from({ length: 9 }, (_, i) => `leaf-${i}`), "left", "right"],
  "former-257": ["former-sixteen", "former-one", "former-page", "former-tail"],
};

function build(group, id, make, compactTree = false) {
  const nodes = new Map();
  let last;
  const root = make(value => {
    const key = core.cid(encode(value));
    last = value;
    nodes.set(key, compactTree ? null : value);
    return key;
  });
  if (compactTree) {
    save(group, id, last);
    assert.equal(root, cid(id));
  } else {
    const pending = [...(labels[id] ?? [])];
    for (const [i, [key, value]] of [...nodes].entries()) {
      if (!names.has(key)) save(group, key === root ? id : pending.shift() ?? `${id}-${i}`, value);
    }
    assert.equal(pending.length, 0, id);
  }
  return { root, objects: nodes.size };
}

function construction(row, expected) {
  const { id, buffers, numbered: count, chain } = row;
  const make = put => {
    if (buffers) return file(runs(buffers), put);
    let child = put(values.get("empty-file"));
    if (count !== undefined) return packDirectory(count, i => numbered(i, child), put);
    for (const [i, name] of chain.split("/").reverse().entries()) {
      child = directory([{ name, kind: i ? "directory" : "file", cid: child }], put);
    }
    return child;
  };
  if (expected) {
    assert.throws(() => build("boundary", id, make), { problem: expected });
    manifest.builds.push({ ...row, expected_error: expected });
  } else {
    const { root, objects } = build("boundary", id, make, chain !== undefined || count > 257);
    manifest.builds.push({ ...row, root: names.get(root), objects });
  }
}

for (const { id, buffers, numbered, chain, expected_error } of source.builds) {
  construction({ id, buffers, numbered, chain }, expected_error);
}
const former = {
  repeat: "repeat", "parts-256": "256", "parts-257": "257", "first-anchor-nine": "nine",
  "height-three": "1024", "height-four": "1025", "last-four": "8192", "needs-five": "8193",
};
for (const { id, buffers } of source.builds) {
  if (buffers?.some(([name]) => name === "anchor")) {
    assert(Object.hasOwn(former, id));
    construction({ id: `former-${former[id]}`, buffers: original(buffers) });
  }
}

save("valid", "chapter", dir(entry("Notes", "page"), entry("blank", "empty-file"),
  entry("empty", "empty-directory", "directory")));
save("valid", "root", dir(entry(".hidden", "page"), entry("chapter", "chapter", "directory"),
  entry("copy", "page"), entry("repeat.bin", "repeat")));
save("boundary", "name-limits", dir(entry("-", "page"), entry("a".repeat(255), "page")));
save("boundary", "index-2048", {
  schema: "file-index", height: 1, total: 196736,
  children: [247, 247, 247, 244].map((size, i) => ({
    length: i === 3 ? 128 : 65536, cid: "0102" + size.toString(16) + Buffer.alloc(size, i).toString("hex"),
  })),
});

for (const { id, raw, key, keyed, expected_error } of negatives(source.malformed, cid, values)) {
  const links = expected_error.step > 2 ? core.verify(key, raw).links : undefined;
  record("malformed", id, raw, { links, keyed, expected_error }, key);
}

for (const { id, value } of source.contextual) {
  if (id === "mixed") {
    save("contextual", id, dir(entry("future", "future-schema", "directory"), entry("page", "page")));
  } else if (id === "merged") {
    save("contextual", id, data(Buffer.concat(runs([["anchor", 1], ["tail", 1]]))));
  } else if (id === "bad-parts") {
    const child = { length: 256 * 65536, parts: 255, width: 16, cid: cid("former-page") };
    save("contextual", id, { schema: "file-index", height: 3, total: 2 * child.length, children: [child, child] });
  } else if (id === "bad-width") {
    const children = [
      { length: 256 << 20, parts: 256, width: 16, cid: cid("large-parent") },
      { length: 4 << 20, parts: 64, width: 7, cid: cid("sixty-four") },
    ];
    save("contextual", id, { schema: "file-index", height: 3, total: 260 << 20, children });
  } else {
    save("contextual", id, contextual(id, value));
  }
}
save("contextual", "retired-child", dir(entry("note", "retired-inline-file"), entry("page", "page")));

function contextual(id, value) {
  if (id === "no-cut") return data(Buffer.alloc(65536));
  const targets = {
    "wrong-kind": ["empty-directory"], "cross-path": ["chapter", "page"],
    "single-root": ["names-257"], tall: ["right"], "wrong-height": ["left", "tall"],
    "wrong-page-role": ["left", "leaf-8"], "false-count": ["left", "right"],
    "false-fence": ["left", "right"], "cross-case": ["cross-case-left", "right"],
    "cross-kind": ["cross-kind-left", "right"],
    "wrong-data-role": ["inline-limit"], "wrong-data-length": ["anchor"],
    "early-split": ["no-cut", "tail"], "late-split": ["merged"], "should-be-flat": ["sixty-four"],
    "unnecessary-level": ["five-twelve"], "bad-length": ["sixty-four", "one-parent"],
    "bad-height": ["eight", "one-parent"], "wrong-index-role": ["anchor", "one-parent"],
    "skipped-anchor": ["anchor"], "skipped-parent": ["skipped-anchor"],
    skipped: ["sixty-four", "skipped-parent"], "shared-parent": ["uncut-eight"],
    "shared-edge": ["sixty-four", "shared-parent"],
  };
  if (value.entries) {
    const entries = value.entries.flatMap(({ name, kind, numbered: start, count }, i) => {
      if (start !== undefined) return Array.from({ length: count }, (_, j) => numbered(start + j, cid("empty-file")));
      if (id === "foreign-child") return { name, kind, cid: "010201ab" };
      if (id === "cross-case-leaf" || id === "cross-kind-leaf") return entry(name, "empty-file", kind);
      return entry(name, targets[id][i], kind);
    });
    return { schema: value.schema, entries };
  }
  if (value.spans) {
    const spans = value.spans.map(({ names, first, last }, i) => {
      let target = targets[id]?.[i];
      if (id === "cross-case-left") target = i === 0 ? "cross-case-leaf" : `leaf-${i}`;
      if (id === "cross-kind-left") target = i === 7 ? "cross-kind-leaf" : `leaf-${i}`;
      return { names, first, last, cid: cid(target) };
    });
    return { schema: value.schema, height: value.height, spans };
  }
  const children = value.children.flatMap(({ length, width, parts, repeat = 1 }, i) =>
    Array(repeat).fill({ length, width, parts, cid: cid(targets[id][i]) }));
  return { schema: value.schema, height: value.height, total: value.total, children };
}

function proof({ id, root, operation, path, range, omit, window, max_objects }, failure) {
  const store = new Map(objects);
  if (omit) assert(store.delete(cid(omit)));
  const visits = [];
  const request = { operation, path, range, window, max_objects };
  const run = () => read(store, { root: cid(root), ...request }, visits);
  let expect, expected_error;
  if (failure) {
    assert.throws(run, error => {
      assert(error instanceof VerificationError);
      assert.equal(error.problem.code, failure, id);
      expected_error = error.problem;
      return true;
    });
  } else {
    expect = run();
    if (operation === "list") {
      expect = { entries: visits.map(key => names.get(key)).filter(name => values.get(name).entries) };
    }
  }
  manifest.reads.push({ id, root, ...request, omit, visits: visits.map(key => names.get(key) ?? key), expect, expected_error });
}
for (const row of source.reads) proof(row, row.expected_error?.code);
proof({ id: "retired-sibling", root: "retired-child", operation: "range", path: "page", range: [0, 4] });
proof({ id: "retired-note", root: "retired-child", operation: "range", path: "note", range: [0, 0] }, "UnsupportedSchema");
proof({ id: "shifted-edges", root: "former-257", operation: "range", range: [16777214, 16777218] });
proof({ id: "shifted-missing", root: "former-257", operation: "range", range: [0, 1], omit: "former-page" }, "UnavailableLocally");
proof({ id: "formerly-too-deep", root: "former-8193", operation: "range", range: [536870912, 536870914] });

function checkpoint(id, { names, rename }, buffers) {
  const result = build("valid", id, put => {
    const empty = put(values.get("empty-file"));
    const entries = Array.from({ length: names }, (_, i) => numbered(i, empty));
    if (rename) entries.find(e => e.name === rename[0]).name = rename[1];
    const archive = directory([
      { name: "album", kind: "directory", cid: directory(entries, put) },
      { name: "clip.bin", kind: "file", cid: file(runs(buffers), put) },
    ], put);
    return directory([
      { name: ".keep", kind: "file", cid: empty }, { name: "archive", kind: "directory", cid: archive },
    ], put);
  });
  manifest.checkpoints.push({ id, names, rename, buffers, ...result });
}
for (const row of source.checkpoints) {
  checkpoint(row.id, row, original(row.buffers));
  if (row.buffers.some(([id]) => id === "anchor")) checkpoint(`anchored-${row.id}`, row, row.buffers);
}
for (const { from, edits } of source.histories) {
  manifest.histories.push({ from, edits: edits.map(edit => {
    const result = { ...edit };
    for (const op of ["replace", "append", "prepend"]) if (edit[op]) result[op] = original(edit[op]);
    return result;
  }) });
}
const anchored = new Set(manifest.checkpoints.map(row => row.id));
manifest.histories.push({
  from: "wide",
  edits: source.histories.flatMap(h => h.edits)
    .map(edit => ({ ...edit, expect: `anchored-${edit.expect}` }))
    .filter(edit => anchored.has(edit.expect)),
});

function literal(raw) {
  return { cid: core.cid(raw), raw_hex: raw.toString("hex") };
}
function commit(id, message, parents) {
  const data_root = manifest.checkpoints.find(row => row.id === id).root;
  const raw = Buffer.concat([
    binary("0101" + data_root + "01010000" + core.schemas.get("commit").namespace_uuid),
    text("commit"), u(1), binary("00" + data_root), u(parents.length), ...parents.map(key => binary("00" + key)),
    u(0), text(message), u(0),
  ]);
  return { id, kind: "commit", ...literal(raw), links: [data_root], data_root, parents, committed_at: null, message, author: null };
}
const wide = commit("wide", "Original clip", []);
const split = commit("split", "Append one byte", [wide.cid]);
const schema = { namespace_uuid: namespace, type: "inline-file", version: "2" };
const leaf = literal(Buffer.concat([binary("010001010000" + namespace), text(schema.type), u(2), u(0), text("1891")]));
const root = literal(encode(dir({ name: "note", kind: "file", cid: leaf.cid },
  { name: "previous", kind: "directory", cid: wide.data_root })));
const editions = {
  ...header, history_bindings: "../public-history-v1/bindings.json", commits: [wide, split],
  upgrade: { schema, content_hex: Buffer.from("1891").toString("hex"), leaf, root },
};

for (const [name, value] of Object.entries({ manifest, editions })) {
  const expected = readFileSync(join(vectors, `${name}.json`), "utf8");
  assert(JSON.stringify(value, null, 2) + "\n" === expected, `different ${name}.json`);
}
console.log(`Reproduced ${ids.size} binaries, manifest.json and editions.json.`);
