import { strict as assert } from "node:assert";
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import objectTable from "../vectors/public-object-v1/bindings.json" with { type: "json" };
import historyTable from "../vectors/public-history-v1/bindings.json" with { type: "json" };
import table from "../vectors/public-filesystem-v1/bindings.json" with { type: "json" };
import { PublicReader } from "./public.mjs";
import { binary, checkHex, checkRoundTrip, expandHex, loadExamples, text, u } from "./fixtures.mjs";
import { FilesystemReader, filesystemBounds } from "./filesystem.mjs";
import { FilesystemBuild, numberedEntries } from "./filesystem-build.mjs";
import { FilesystemWalk } from "./filesystem-walk.mjs";

const objects = new PublicReader(objectTable, historyTable);
const v1 = new FilesystemReader(objects, table);
const upgraded = new FilesystemReader(objects, table, { testInlineV2: true });
const { dir, manifest, cases } = loadExamples("public-filesystem-v1", filesystemBounds,
  "frozen-on-approved-merge", ["valid", "boundary"]);
const checkpoints = new Map(manifest.checkpoints.map(row => [row.id, row]));
const ids = new Map(cases.map(({ row }) => [row.id, row.cid]));
const examples = new Map(cases.map(({ row, raw }) => [row.cid, raw]));
const contents = new Map(cases.filter(({ row }) => row.value.content_hex !== undefined)
  .map(({ row }) => [row.id, binary(expandHex(row.value.content_hex))]));
const inputs = runs => runs.map(([id, copies]) => [contents.get(id), copies]);

// Neither the writer's inventory nor the application's path selection determines retention.
function reachable(root, source) {
  const pending = new Set([root]);
  const graph = new Map();
  for (const cid of pending) {
    const { raw, links } = objects.verify(cid, source.get(cid), "Local");
    graph.set(cid, raw);
    for (const child of links) pending.add(child);
  }
  return graph;
}

function named(entries, name, kind) {
  const entry = entries.find(item => item.name === name);
  assert.equal(entry?.kind, kind, name);
  return entry;
}

function importTree(build, { names, rename, buffers }) {
  const empty = build.file([]);
  const album = numberedEntries(0, names, empty);
  if (rename) named(album, rename[0], "file").name = rename[1];
  const archive = build.directory([
    { name: "clip.bin", kind: "file", cid: build.file(inputs(buffers)) },
    { name: "album", kind: "directory", cid: build.directory(album) },
  ]);
  return build.directory([
    { name: "archive", kind: "directory", cid: archive },
    { name: ".keep", kind: "file", cid: empty },
  ]);
}

function editFile(build, walk, cid, operation, change) {
  if (operation === "replace") return build.file(inputs(change));
  assert(["append", "prepend", "trim", "drop"].includes(operation));
  const old = walk.parts(cid);
  const size = old.reduce((n, bytes) => n + bytes.length, 0);
  const start = operation === "drop" ? change : 0;
  const end = operation === "trim" ? size - change : size;
  assert(0 <= start && start <= end && end <= size);

  // Compact equal buffers, not old cut positions. The builder splits from offset zero.
  const runs = operation === "prepend" ? inputs(change) : [];
  let offset = 0;
  for (const part of old) {
    if (offset < end && start < offset + part.length) {
      const bytes = part.subarray(Math.max(0, start - offset), end - offset);
      const last = runs.at(-1);
      if (last && last[0].equals(bytes)) last[1]++;
      else runs.push([bytes, 1]);
    }
    offset += part.length;
  }
  if (operation === "append") runs.push(...inputs(change));
  return build.file(runs);
}

function apply(build, root, edit) {
  assert.equal(Object.keys(edit).length, 1);
  const [[operation, change]] = Object.entries(edit);
  const walk = new FilesystemWalk(v1, build.objects);
  const list = cid => [...walk.entries(walk.directory(cid))];
  const top = list(root);
  const archive = named(top, "archive", "directory");
  const entries = list(archive.cid);
  if (["add", "remove", "rename"].includes(operation)) {
    const album = named(entries, "album", "directory");
    const files = list(album.cid);
    if (operation === "add") files.push({ name: change, kind: "file", cid: build.file([]) });
    if (operation === "remove") files.splice(files.indexOf(named(files, change, "file")), 1);
    if (operation === "rename") named(files, change[0], "file").name = change[1];
    album.cid = build.directory(files);
  } else {
    const clip = named(entries, "clip.bin", "file");
    clip.cid = editFile(build, walk, clip.cid, operation, change);
  }
  archive.cid = build.directory(entries);
  return build.directory(top);
}

test("each edit restores every reachable byte for both original and newly anchoring blocks", () => {
  assert.equal(checkpoints.size, 16);
  assert.equal(checkpoints.size, manifest.checkpoints.length);
  assert.deepEqual(manifest.histories.map(h => h.edits.length), [15, 6, 11]);
  const compared = new Set();
  for (const { from, edits } of manifest.histories) {
    const retained = new FilesystemBuild(v1);
    let root = importTree(retained, checkpoints.get(from));
    function compare(id) {
      const row = checkpoints.get(id);
      const clean = new FilesystemBuild(v1);
      const fresh = importTree(clean, row);
      assert.equal(root, fresh, `clean root: ${id}`);
      assert.equal(root, row.root, `committed root: ${id}`);
      const actual = reachable(root, retained.objects);
      assert.equal(actual.size, row.objects, id);
      assert.deepEqual(actual, reachable(fresh, clean.objects), `clean graph: ${id}`);
      assert.deepEqual(actual, reachable(row.root, examples), `committed graph: ${id}`);
    }
    compare(from);
    for (const { expect, ...edit } of edits) {
      root = apply(retained, root, edit);
      compare(expect);
      compared.add(expect);
    }
  }
  assert.deepEqual(compared, new Set(checkpoints.keys()));
});

const editions = JSON.parse(readFileSync(join(dir, "editions.json"), "utf8"));
const { commits, upgrade, ...bindings } = editions;
assert.deepEqual(bindings, {
  status: "frozen-on-approved-merge", table_version: 1, bindings: "bindings.json",
  history_bindings: "../public-history-v1/bindings.json",
});
assert.deepEqual(commits.map(row => row.id), ["wide", "split"]);
const [first, second] = commits;
const citations = new Map(examples);
for (const { cid, raw_hex } of [...commits, upgrade.leaf, upgrade.root]) {
  const raw = binary(raw_hex);
  checkHex(raw, raw_hex, cid);
  assert(!citations.has(cid));
  citations.set(cid, raw);
}

function retain(cid) {
  return new Map([...reachable(cid, citations)].map(([key, raw]) => [key, Buffer.from(raw)]));
}

function openCommit(store, cid) {
  const envelope = objects.verify(cid, store.get(cid), "Local");
  const commit = objects.decode(objects.prefix(envelope), "commit");
  assert.deepEqual(envelope.links, [commit.data_root]);
  return commit;
}

function clipBytes(id) {
  return Buffer.concat(inputs(checkpoints.get(id).buffers).flatMap(([bytes, n]) => Array(n).fill(bytes)));
}

test("the two retained editions share exactly the complete album graph", () => {
  const secondCopy = retain(second.cid);
  const shared = new Map([...retain(first.cid)].filter(([cid]) => secondCopy.has(cid)));
  assert.deepEqual(shared, reachable(ids.get("names-257"), examples));
});

for (const [label, reader] of [["v1", v1], ["upgraded", upgraded]]) {
  test(`${label} reader reopens both commits with only their own retained bytes`, () => {
    assert.notEqual(first.data_root, second.data_root);
    assert.deepEqual(first.parents, []);
    assert.deepEqual(second.parents, [first.cid]);
    for (const row of [second, first]) {
      const store = retain(row.cid);
      if (row === second) {
        assert(!store.has(first.cid));
        assert(!store.has(first.data_root));
      }
      const commit = openCommit(store, row.cid);
      checkRoundTrip(objects, row, store.get(row.cid), commit);
      const root = commit.data_root;
      assert.equal(root, checkpoints.get(row.id).root);
      assert.deepEqual(row.links, [root]);
      const read = (path, operation = "file") => new FilesystemWalk(reader, store).read(root, { path, operation });
      assert.deepEqual(read("archive/clip.bin"), clipBytes(row.id));
      assert.deepEqual(read(".keep"), Buffer.alloc(0));
      assert.deepEqual(read("archive/album/n0000256"), Buffer.alloc(0));
      const album = read("archive/album", "lookup");
      assert.equal(album.cid, ids.get("names-257"));
      assert.deepEqual(read("archive/album", "list"), numberedEntries(0, 257, ids.get("empty-file")));
      assert.deepEqual(reachable(album.cid, store), reachable(album.cid, examples));
      assert.deepEqual(store, reachable(row.cid, citations));
    }
  });
}

test("a missing proof page, changed local bytes and a CID-valid draft link are not absence", () => {
  const store = retain(second.cid);
  const root = openCommit(store, second.cid).data_root;
  const gap = () => new FilesystemWalk(v1, store).read(root,
    { operation: "lookup", path: "archive/album/n0000255-" });
  assert.equal(gap(), "Absent");
  const cid = ids.get("leaf-8");
  assert(store.delete(cid));
  assert.throws(gap, { problem: { step: 1, fault: "Local", code: "UnavailableLocally", cid } });

  const data = store.get(ids.get("split-data"));
  data[0] ^= 1;
  assert.throws(() => new FilesystemWalk(v1, store).read(root,
    { operation: "file", path: "archive/clip.bin" }), {
    problem: { step: 1, fault: "Local", code: "CorruptLocalData", computed_cid: objects.cid(data) },
  });
  const raw = store.get(second.cid);
  raw[2] = 0x82;
  const changed = objects.cid(raw);
  assert.throws(() => openCommit(store, second.cid), {
    problem: { step: 1, fault: "Local", code: "CorruptLocalData", computed_cid: changed },
  });
  assert.throws(() => openCommit(new Map([[changed, raw]]), changed), {
    problem: { step: 2, fault: "PostCid", code: "DraftNotAllowed", id: "82" },
  });
});

test("only the upgraded reader opens the test-only inline v2 beside an unchanged v1 tree", () => {
  const { schema, leaf, root } = upgrade;
  assert.deepEqual(schema, { namespace_uuid: v1.namespace, type: "inline-file", version: "2" });
  const content = binary(upgrade.content_hex);
  const prefix = Buffer.concat([
    binary("010001010000"), binary(v1.namespace), text("inline-file"), u(2),
  ]);
  const raw = Buffer.concat([prefix, Buffer.of(0), u(content.length), content]);
  const build = new FilesystemBuild(v1);
  const mixed = build.directory([
    { name: "previous", kind: "directory", cid: first.data_root },
    { name: "note", kind: "file", cid: objects.cid(raw) },
  ]);
  assert.deepEqual(raw, citations.get(leaf.cid));
  assert.equal(mixed, root.cid);
  assert.deepEqual(build.objects.get(mixed), citations.get(root.cid));

  const store = retain(root.cid);
  const read = (reader, path) => new FilesystemWalk(reader, store).read(root.cid, { operation: "file", path });
  for (const reader of [v1, upgraded]) {
    assert.deepEqual(read(reader, "previous/archive/clip.bin"), clipBytes(first.id));
  }
  assert.throws(() => read(v1, "note"), {
    problem: { step: 6, fault: "PostCid", code: "UnsupportedSchema", cid: leaf.cid, ...schema },
  });
  assert.deepEqual(read(upgraded, "note"), content);
  assert.deepEqual(store, reachable(root.cid, citations));
  const damaged = store.get(leaf.cid);
  damaged[prefix.length] ^= 1;
  const cid = objects.cid(damaged);
  for (const reader of [v1, upgraded]) {
    assert.throws(() => read(reader, "note"), {
      problem: { step: 1, fault: "Local", code: "CorruptLocalData", computed_cid: cid },
    });
  }
  const rehashed = objects.verify(cid, damaged, "Local");
  assert.throws(() => v1.decode(rehashed), {
    problem: { step: 6, fault: "PostCid", code: "UnsupportedSchema", cid, ...schema },
  });
  assert.throws(() => upgraded.decode(rehashed), {
    problem: { step: 6, fault: "PostCid", code: "MalformedEncoding" },
  });
});
