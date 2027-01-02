// Synthetic inputs only. These builders share the vector table, not a shipping codec.
import { strict as assert } from "node:assert";
import objectTable from "../vectors/public-object-v1/bindings.json" with { type: "json" };
import historyTable from "../vectors/public-history-v1/bindings.json" with { type: "json" };
import bindings from "../vectors/public-filesystem-v1/bindings.json" with { type: "json" };
import { binary, text, u } from "./fixtures.mjs";
import { PublicReader, VerificationError } from "./public.mjs";

export const core = new PublicReader(objectTable, historyTable);
export const namespace = "7e16ab78b862400fba510c6fba685005";
export const types = [
  "directory", "directory-leaf", "directory-index", "inline-file", "flat-file", "file-index", "data",
];
assert.deepEqual(bindings, {
  table_version: 1, status: "frozen-on-approved-merge", object_bindings: "../public-object-v1/bindings.json",
  symbols: { FS_NS: namespace },
  schemas: Object.fromEntries(types.map(type => [type, { type, version: "1" }])),
});

export const bounds = {
  NameBytes: 255, PathBytes: 4096, Components: 64, DirectoryEntries: 256,
  LeafEntries: 32, DirectoryHeight: 5, DirectoryWidth: 8, DirectoryNames: 1_048_576,
  InlineBytes: 16_384, DataBytes: 1_048_576, FlatBytes: 268_435_456, FlatParts: 256,
  FileBytes: 1_073_741_824, FileParts: 16_384, FileHeight: 4, FileWidth: 16,
  IndexRawBytes: 2048, IndexEntityBytes: 2048,
};

export function linksOf(value) {
  const refs = value.entries ?? value.spans ?? value.children ?? [];
  return [...new Set(refs.map(row => row.cid))].sort();
}

function fields(value) {
  const { entries, spans, children, height, total, content } = value;
  const ref = cid => binary("00" + cid);
  switch (value.schema) {
    case "directory":
    case "directory-leaf":
      return [u(entries.length), ...entries.flatMap(({ name, kind, cid }) =>
        [text(name), binary(kind === "file" ? "00" : "01"), ref(cid)])];
    case "directory-index":
      return [u(height), u(spans.length), ...spans.flatMap(({ names, first, last, cid }) =>
        [u(names), text(first), text(last), ref(cid)])];
    case "inline-file":
    case "data":
      return [u(content.length), content];
    case "flat-file":
    case "file-index":
      return [
        ...(height ? [u(height)] : []), u(total), u(children.length),
        ...children.flatMap(({ length, width, parts, cid }) =>
          height > 1 ? [u(length), u(width), u(parts), ref(cid)] : [u(length), ref(cid)]),
      ];
    default: throw new Error(`Unknown fixture schema ${value.schema}`);
  }
}

export function encode(value) {
  const links = linksOf(value);
  return Buffer.concat([
    binary("01"), u(links.length), ...links.map(binary), binary("01010000" + namespace),
    text(value.schema), u(1), ...fields(value),
  ]);
}

function checkLimit(field, actual) {
  const limit = bounds[field];
  if (actual > limit) {
    throw new VerificationError("build", "BoundsExceeded", { field, actual, limit }, "Input");
  }
}

export function validName(name) {
  return name.length <= bounds.NameBytes && /^[a-zA-Z0-9._-]+$/.test(name) && !name.endsWith(".")
    && !/^(con|prn|aux|nul|com[0-9]|lpt[0-9])$/i.test(name.split(".", 1)[0]);
}

export function numbered(i, cid) {
  return { name: `n${String(i).padStart(7, "0")}`, kind: "file", cid };
}

// The million-name recipe supplies already sorted entries one leaf at a time.
export function packDirectory(count, entry, put) {
  checkLimit("DirectoryNames", count);
  const batch = (start, size) => Array.from({ length: size }, (_, i) => entry(start + i));
  if (count <= bounds.DirectoryEntries) return put({ schema: "directory", entries: batch(0, count) });
  let level = [];
  for (let i = 0; i < count; i += bounds.LeafEntries) {
    const entries = batch(i, Math.min(count - i, bounds.LeafEntries));
    const cid = put({ schema: "directory-leaf", entries });
    level.push({ names: entries.length, first: entries[0].name, last: entries.at(-1).name, cid });
  }
  for (let height = 1; level.length > 1; height++) {
    const next = [];
    for (let i = 0; i < level.length; i += bounds.DirectoryWidth) {
      const spans = level.slice(i, i + bounds.DirectoryWidth);
      const cid = put({ schema: "directory-index", height, spans });
      const names = spans.reduce((n, span) => n + span.names, 0);
      next.push({ names, first: spans[0].first, last: spans.at(-1).last, cid });
    }
    level = next;
  }
  return level[0].cid;
}

export function directory(entries, put) {
  checkLimit("DirectoryNames", entries.length);
  const sorted = entries.toSorted((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
  assert(sorted.every(entry => validName(entry.name) && ["file", "directory"].includes(entry.kind)));
  assert.equal(new Set(sorted.map(entry => entry.name.toLowerCase())).size, entries.length);
  return packDirectory(sorted.length, i => sorted[i], put);
}

const wrap = n => BigInt.asUintN(64, n);
const gear = Array.from({ length: 256 }, (_, i) => {
  let z = wrap(BigInt(i + 1) * 0x9e3779b97f4a7c15n);
  z = wrap((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n);
  z = wrap((z ^ (z >> 27n)) * 0x94d049bb133111ebn);
  return z ^ (z >> 31n);
});

export function firstCut(bytes) {
  let h = 0n;
  for (let i = 0; i < bytes.length; i++) {
    h = wrap(2n * h + gear[bytes[i]]);
    const n = i + 1;
    if (n === bounds.DataBytes || (n >= 65_536 && h < (n < 262_144 ? 1n << 45n : 1n << 47n))) {
      return n;
    }
  }
  return 0;
}

export function anchor(cid) {
  return (Number.parseInt(cid.slice(6, 8), 16) & 3) === 0;
}

function fileParts(buffers, put) {
  const parts = [];
  const complete = new Map();
  let tail = Buffer.alloc(0);
  function emit(content) {
    const cid = put({ schema: "data", content });
    const part = { length: content.length, cid };
    parts.push(part);
    return part;
  }
  for (const buffer of buffers) {
    // Only reuse a whole buffer proven to start AND end at a Gear reset.
    if (!tail.length && complete.has(buffer)) {
      parts.push(complete.get(buffer));
      continue;
    }
    tail = tail.length ? Buffer.concat([tail, buffer]) : buffer;
    for (let n; (n = firstCut(tail));) {
      const part = emit(tail.subarray(0, n));
      if (tail === buffer && n === buffer.length) complete.set(buffer, part);
      tail = tail.subarray(n);
    }
  }
  if (tail.length) emit(tail);
  return parts;
}

export function file(buffers, put) {
  const total = buffers.reduce((n, b) => n + b.length, 0);
  checkLimit("FileBytes", total);
  if (total <= bounds.InlineBytes) return put({ schema: "inline-file", content: Buffer.concat(buffers) });
  let level = fileParts(buffers, put);
  if (level.length <= bounds.FlatParts && total <= bounds.FlatBytes) {
    return put({ schema: "flat-file", total, children: level });
  }
  for (let height = 1; ; height++) {
    checkLimit("FileHeight", height);
    if (level.length <= bounds.FileWidth) {
      return put({ schema: "file-index", height, total, children: level });
    }
    const next = [];
    for (let start = 0; start < level.length;) {
      let end = Math.min(start + 8, level.length);
      while (end < level.length && end - start < bounds.FileWidth && !anchor(level[end - 1].cid)) {
        end++;
      }
      const children = level.slice(start, end);
      const length = children.reduce((n, child) => n + child.length, 0);
      const parts = children.reduce((n, child) => n + (child.parts ?? 1), 0);
      const cid = put({ schema: "file-index", height, total: length, children });
      next.push({ length, width: children.length, parts, cid });
      start = end;
    }
    level = next;
  }
}
