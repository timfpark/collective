import { strict as assert } from "node:assert";
import { Input, VerificationError, checkLinks } from "./public.mjs";

export const filesystemBounds = {
  NameBytes: 255, PathBytes: 4_096, Components: 64,
  DirectoryEntries: 256, LeafEntries: 32, DirectoryHeight: 5, DirectoryWidth: 8,
  DirectoryNames: 1_048_576,
  InlineBytes: 16_384, DataBytes: 1_048_576, FlatBytes: 268_435_456, FlatParts: 256,
  FileBytes: 1_073_741_824, FileParts: 16_384, FileHeight: 4, FileWidth: 16,
  IndexRawBytes: 2_048, IndexEntityBytes: 2_048,
};

const namespace = "7e16ab78b862400fba510c6fba685005";
const types = [
  "directory", "directory-leaf", "directory-index", "inline-file", "data", "flat-file", "file-index",
];

export function requireValid(condition) {
  if (!condition) throw new VerificationError(6, "MalformedEncoding");
}

export function bound(field, actual, step = 6) {
  const limit = filesystemBounds[field];
  if (actual > limit) {
    if (actual <= Number.MAX_SAFE_INTEGER) actual = Number(actual);
    throw new VerificationError(step, "BoundsExceeded", { field, actual, limit },
      step === "build" ? "Input" : "PostCid");
  }
}

function validName(name) {
  return name.length >= 1 && name.length <= filesystemBounds.NameBytes &&
    !/[^a-zA-Z0-9._-]/.test(name) && !name.endsWith(".") &&
    !/^(con|prn|aux|nul|com[0-9]|lpt[0-9])(\.|$)/i.test(name);
}

export function components(path) {
  if (path === "") return [];
  if (typeof path === "string" && Buffer.byteLength(path) <= filesystemBounds.PathBytes) {
    const names = path.split("/");
    if (names.length <= filesystemBounds.Components && names.every(validName)) return names;
  }
  throw new VerificationError(0, "InvalidPath", {}, "Request");
}

const minimum = 65_536;
const wrap = value => BigInt.asUintN(64, value);
const gear = Array.from({ length: 256 }, (_, i) => {
  let z = wrap(BigInt(i + 1) * 0x9e3779b97f4a7c15n);
  z = wrap((z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n);
  z = wrap((z ^ (z >> 27n)) * 0x94d049bb133111ebn);
  return z ^ (z >> 31n);
});

export class Gear {
  size = 0;
  hash = 0n;

  push(byte) {
    this.hash = wrap(2n * this.hash + gear[byte]);
    this.size++;
    const bits = this.size < 262_144 ? 19n : 17n;
    if (this.size < filesystemBounds.DataBytes &&
        (this.size < minimum || (this.hash >> (64n - bits)) !== 0n)) return false;
    this.size = 0;
    this.hash = 0n;
    return true;
  }
}

export function firstCut(content) {
  const splitter = new Gear();
  return content.findIndex(byte => splitter.push(byte)) + 1;
}

export function endsGroup(width, cid) {
  return width === filesystemBounds.FileWidth ||
    (width >= 8 && (Number.parseInt(cid.slice(6, 8), 16) & 3) === 0);
}

export function pageExtent({ entries, spans }) {
  if (entries) return { names: entries.length, first: entries[0]?.name, last: entries.at(-1)?.name };
  return {
    names: spans.reduce((sum, span) => sum + span.names, 0),
    first: spans[0].first, last: spans.at(-1).last,
  };
}

export function partCount(children) {
  return children.reduce((sum, child) => sum + (child.parts ?? 1), 0);
}

export function checkChild(height, { length, width, parts = 1 }, right) {
  const tail = right ? 1 : 0;
  if (height > 1) {
    requireValid(right || width >= 8);
    requireValid(parts >= (width - tail) * 8 ** (height - 2) + tail &&
      parts <= width * 16 ** (height - 2));
  }
  requireValid(length >= (parts - tail) * minimum + tail &&
    length <= parts * filesystemBounds.DataBytes);
}

// A directory entry claims only a kind. A page or part also claims its extent.
function declare(claims, cid, claim) {
  const previous = claims.get(cid);
  if (previous) {
    for (const field of Object.keys(claim)) {
      if (field in previous) requireValid(previous[field] === claim[field]);
    }
  }
  claims.set(cid, { ...previous, ...claim });
}

function description(value) {
  const { schema, height, children, total, content } = value;
  switch (schema) {
    case "directory":
    case "directory-index":
    case "directory-leaf":
      return { kind: schema === "directory-leaf" ? "leaf" : "directory",
        height: height ?? 0, ...pageExtent(value) };
    case "inline-file":
    case "flat-file":
      return { kind: "file", height: 0 };
    case "file-index":
      return { kind: "file", height, length: total, width: children.length, parts: partCount(children) };
    case "data":
      return { kind: "data", length: content.length };
  }
}

class FilesystemInput extends Input {
  claims = new Map();
  folded = new Set();

  // Input.count bounds the u64 before converting to Number. Even a sum of
  // 16 maximum-size children is exact; only Gear uses wrapping arithmetic.
  number(field, minBytes = 0, min = 1, limit = filesystemBounds[field]) {
    const value = this.count(minBytes, limit, field);
    requireValid(value >= min);
    return value;
  }

  name(repeat = false) {
    const name = this.take(this.number("NameBytes", 1)).toString("latin1");
    requireValid(validName(name));
    if (repeat) {
      requireValid(name === this.last);
    } else {
      requireValid(this.last === undefined || this.last < name);
      requireValid(!this.folded.has(name.toLowerCase()));
      this.folded.add(name.toLowerCase());
      this.last = name;
    }
    return name;
  }

  directory(schema) {
    const n = schema === "directory" ? this.number("DirectoryEntries", 8, 0)
      : this.number("LeafEntries", 8);
    const entries = [];
    for (let i = 0; i < n; i++) {
      const name = this.name();
      const kind = ["file", "directory"][this.byte()];
      requireValid(kind !== undefined);
      const cid = this.taggedCid();
      declare(this.claims, cid, { kind });
      entries.push({ name, kind, cid });
    }
    return { schema, entries };
  }

  directoryIndex(schema) {
    const height = this.number("DirectoryHeight");
    const width = this.number("DirectoryWidth", 10);
    const capacity = filesystemBounds.LeafEntries * filesystemBounds.DirectoryWidth ** (height - 1);
    const spans = [];
    for (let i = 0; i < width; i++) {
      const names = this.number("DirectoryNames", 0, 1, capacity);
      requireValid(i === width - 1 || names === capacity);
      const first = this.name();
      const last = this.name(names === 1);
      const cid = this.taggedCid();
      requireValid(!this.claims.has(cid));
      this.claims.set(cid, { kind: height === 1 ? "leaf" : "directory",
        height: height - 1, names, first, last });
      spans.push({ names, first, last, cid });
    }
    return { schema, height, spans };
  }

  manifest(schema) {
    const flat = schema === "flat-file";
    const height = flat ? 1 : this.number("FileHeight");
    const total = flat ? this.number("FlatBytes", 0, filesystemBounds.InlineBytes + 1)
      : this.number("FileBytes");
    const width = this.number(flat ? "FlatParts" : "FileWidth", height === 1 ? 6 : 8);
    const children = [];
    let bytes = 0;
    let parts = 0;
    for (let i = 0; i < width; i++) {
      const child = { length: this.number(height === 1 ? "DataBytes" : "FileBytes") };
      if (height > 1) {
        child.width = this.number("FileWidth");
        child.parts = this.number("FileParts");
      }
      checkChild(height, child, i === width - 1);
      const cid = this.taggedCid();
      const role = height === 1 ? { kind: "data" } : { kind: "file", height: height - 1 };
      declare(this.claims, cid, { ...role, ...child });
      bytes += child.length;
      parts += child.parts ?? 1;
      bound("FileBytes", bytes);
      bound("FileParts", parts);
      children.push({ ...child, cid });
    }
    requireValid(bytes === total);
    return flat ? { schema, total, children } : { schema, height, total, children };
  }

  fields(schema) {
    switch (schema) {
      case "directory":
      case "directory-leaf":
        return this.directory(schema);
      case "directory-index":
        return this.directoryIndex(schema);
      case "data":
        return { schema, content: this.take(this.number("DataBytes", 1)) };
      case "inline-file":
        return { schema, content: this.take(this.number("InlineBytes", 1, 0)) };
      case "flat-file":
      case "file-index":
        return this.manifest(schema);
      default:
        assert.fail(`No decoder for ${schema}`);
    }
  }
}

export class FilesystemReader {
  constructor(objects, table, { testInlineV2 = false } = {}) {
    assert.deepEqual(table, {
      table_version: 1, status: "frozen-on-approved-merge", object_bindings: "../public-object-v1/bindings.json",
      symbols: { FS_NS: namespace },
      schemas: Object.fromEntries(types.map(type => [type, { type, version: "1" }])),
    });
    this.objects = objects;
    this.namespace = namespace;
    this.testInlineV2 = testInlineV2;
  }

  decode(envelope, { keyed, output_limit, role, claims } = {}) {
    const { raw, cid, links, envelopeLength } = envelope;
    const { schema, fields } = this.objects.entity(envelope, { keyed, output_limit });
    const inlineV2 = this.testInlineV2 && schema.type === "inline-file" && schema.version === "2";
    if (schema.namespace_uuid !== namespace || !types.includes(schema.type) ||
        (schema.version !== "1" && !inlineV2)) {
      throw new VerificationError(6, "UnsupportedSchema", { cid, ...schema });
    }
    if (schema.type === "file-index") {
      bound("IndexRawBytes", raw.length);
      bound("IndexEntityBytes", raw.length - envelopeLength - 4);
    }
    const input = new FilesystemInput(fields, 6, this.objects.ids);
    if (inlineV2) requireValid(input.byte() === 0);
    const value = input.fields(schema.type);
    input.end();
    checkLinks(links, [...input.claims.keys()].sort());

    const actual = description(value);
    const actualRole = role === "file" || role === "directory" ? actual.kind : value.schema;
    if (role && actualRole !== role) throw new VerificationError(6, "WrongEntityType");
    if (claims) {
      declare(claims, cid, actual);
      for (const [child, claim] of input.claims) declare(claims, child, claim);
    }
    return value;
  }
}
